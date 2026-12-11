import {
  CheckpointId,
  CheckpointScopeId,
  ContextHandoffId,
  MessageId,
  NodeId,
  PlanId,
  PromachosVoiceCallId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import {
  cleanPromachosNoticeLabel,
  isPromachosNoticeEqual,
  promachosNoticeForTurnItem,
  promachosStartsTimeGroup,
  promachosTurnItemDisposition,
  resolvePromachosNoticeTarget,
} from "./items.ts";

const now = DateTime.makeUnsafe("2026-01-01T00:00:00.000Z");

const base = {
  id: TurnItemId.make("item-1"),
  threadId: ThreadId.make("thread-1"),
  runId: RunId.make("run-1"),
  nodeId: null,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  status: "completed" as const,
  title: null,
  startedAt: now,
  completedAt: now,
  updatedAt: now,
};

describe("promachosTurnItemDisposition", () => {
  it("keeps conversation messages, plans, interactive request cards, errors, interrupt results, and created threads", () => {
    const keptItems: ReadonlyArray<OrchestrationV2TurnItem> = [
      {
        ...base,
        type: "user_message",
        createdBy: "user",
        creationSource: "web",
        messageId: MessageId.make("msg-u"),
        inputIntent: "turn_start",
        text: "hi",
        attachments: [],
      },
      {
        ...base,
        type: "assistant_message",
        messageId: MessageId.make("msg-a"),
        text: "hello",
        streaming: false,
      },
      {
        ...base,
        type: "proposed_plan",
        planId: PlanId.make("plan-1"),
        markdown: "# Plan",
        streaming: false,
      },
      {
        ...base,
        type: "secret_request",
        label: "API Key",
        reason: "Needed for deploy",
        secretStatus: "pending",
      },
      {
        ...base,
        type: "feedback_request",
        preview: {
          kind: "bug",
          subject: "Bug report",
          expected: "Works",
          actual: "Broken",
          workaround: "None",
          trace: null,
        },
        feedbackStatus: "pending",
      },
      {
        ...base,
        type: "handoff_request",
        handoffStatus: "pending",
      },
      {
        ...base,
        type: "link_request",
        reason: "Need linked host",
        linkStatus: "pending",
      },
      {
        ...base,
        type: "error",
        failure: {
          class: "provider_error",
          message: "Provider failed",
          code: null,
          retryable: false,
        },
      },
      {
        ...base,
        type: "run_interrupt_result",
        message: "Stopped",
      },
      {
        ...base,
        type: "thread_created",
        targetThreadId: ThreadId.make("thread-2"),
        targetRunId: null,
        targetProviderInstanceId: ProviderInstanceId.make("provider-1"),
        targetModel: "gpt-5",
      },
    ];

    for (const item of keptItems) {
      expect(promachosTurnItemDisposition(item), item.type).toBe("keep");
    }
  });

  it("keeps an MCP sign-in system_notice, shows warnings and errors as notices, and hides the rest", () => {
    const withSignIn: OrchestrationV2TurnItem = {
      ...base,
      providerThreadId: ProviderThreadId.make("pt-1"),
      type: "system_notice",
      message: "Sign in to Linear",
      mcpSignIn: { server: "linear" },
    };
    const withoutProviderThread: OrchestrationV2TurnItem = {
      ...base,
      providerThreadId: null,
      type: "system_notice",
      message: "Sign in to Linear",
      mcpSignIn: { server: "linear" },
    };
    const plainNotice: OrchestrationV2TurnItem = {
      ...base,
      type: "system_notice",
      message: "Updated routines",
    };

    expect(promachosTurnItemDisposition(withSignIn)).toBe("keep");
    expect(promachosTurnItemDisposition(withoutProviderThread)).toBe("hide");
    expect(promachosTurnItemDisposition(plainNotice)).toBe("hide");
    expect(promachosTurnItemDisposition({ ...plainNotice, level: "info" })).toBe("hide");
    expect(promachosTurnItemDisposition({ ...plainNotice, level: "warning" })).toBe("notice");
    expect(promachosTurnItemDisposition({ ...plainNotice, level: "error" })).toBe("notice");
  });

  it("keeps failed compaction and hides non-failed compaction", () => {
    const failed: OrchestrationV2TurnItem = {
      ...base,
      status: "failed",
      type: "compaction",
      driver: ProviderDriverKind.make("claudeAgent"),
      summary: "Out of context",
    };
    const completed: OrchestrationV2TurnItem = {
      ...base,
      status: "completed",
      type: "compaction",
      driver: ProviderDriverKind.make("claudeAgent"),
    };
    const running: OrchestrationV2TurnItem = {
      ...base,
      status: "running",
      type: "compaction",
      driver: ProviderDriverKind.make("claudeAgent"),
    };

    expect(promachosTurnItemDisposition(failed)).toBe("keep");
    expect(promachosTurnItemDisposition(completed)).toBe("hide");
    expect(promachosTurnItemDisposition(running)).toBe("hide");
  });

  it("classifies handoff and fork items as notice and hides task and wake rows", () => {
    const quietItems: ReadonlyArray<OrchestrationV2TurnItem> = [
      {
        ...base,
        type: "subagent",
        subagentId: NodeId.make("sub-1"),
        origin: "app_owned",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: ProviderInstanceId.make("provider-1"),
        childThreadId: ThreadId.make("child-1"),
        prompt: "Check tests",
        result: null,
      },
      {
        ...base,
        type: "notification",
        source: { kind: "system" },
        outcome: "completed",
        summary: "Done",
      },
    ];
    for (const item of quietItems) {
      expect(promachosTurnItemDisposition(item), item.type).toBe("hide");
    }
    const noticeItems: ReadonlyArray<OrchestrationV2TurnItem> = [
      {
        ...base,
        type: "handoff",
        contextHandoffId: ContextHandoffId.make("handoff-1"),
        fromProviderThreadIds: [],
        toProviderThreadId: ProviderThreadId.make("pt-2"),
        fromProviderInstanceIds: [],
        toProviderInstanceId: ProviderInstanceId.make("provider-2"),
        strategy: "full_thread_summary",
      },
      {
        ...base,
        type: "fork",
        providerThreadId: undefined,
        source: { type: "node", nodeId: NodeId.make("node-1") },
        targetThreadId: ThreadId.make("thread-fork"),
      },
    ];

    for (const item of noticeItems) {
      expect(promachosTurnItemDisposition(item), item.type).toBe("notice");
    }
  });

  it("hides technical tool, reasoning, approval, user input, checkpoint, and interrupt request items", () => {
    const hiddenItems: ReadonlyArray<OrchestrationV2TurnItem> = [
      { ...base, type: "reasoning", text: "thinking", streaming: false },
      { ...base, type: "todo_list", planId: PlanId.make("plan-2"), steps: [] },
      {
        ...base,
        type: "user_input_request",
        requestId: RuntimeRequestId.make("req-1"),
        questions: [],
      },
      { ...base, type: "file_change", fileName: "a.ts" },
      { ...base, type: "command_execution", input: "ls" },
      { ...base, type: "file_search", pattern: "*.ts" },
      { ...base, type: "web_search", patterns: ["test"] },
      {
        ...base,
        type: "approval_request",
        requestId: RuntimeRequestId.make("req-2"),
        requestKind: "command",
      },
      {
        ...base,
        type: "checkpoint",
        checkpointId: CheckpointId.make("cp-1"),
        scopeId: CheckpointScopeId.make("scope-1"),
        files: [],
      },
      { ...base, type: "run_interrupt_request", message: "Stopping" },
      { ...base, type: "dynamic_tool", toolName: "mcp__t3-code__request_secret", input: {} },
    ];

    for (const item of hiddenItems) {
      expect(promachosTurnItemDisposition(item), item.type).toBe("hide");
    }
  });
});

describe("question wakes in Promachos mode", () => {
  // A remote child's user_input with responseType "message" reaches the parent only as this wake.
  const wake = (fields: object): OrchestrationV2TurnItem =>
    ({
      ...base,
      type: "notification",
      source: { kind: "delegated_task", taskIds: [NodeId.make("task-1")] },
      outcome: "updated",
      summary: "Remote delegated task has a question",
      ...fields,
    }) as OrchestrationV2TurnItem;

  it("keeps a question or approval wake visible, also from before `request` existed, and hides other wakes", () => {
    const question = wake({ request: "question" });
    expect(promachosTurnItemDisposition(question)).toBe("notice");
    expect(promachosNoticeForTurnItem(question)).toEqual({
      label: "Remote delegated task has a question",
      tone: "warning",
      target: { subagentId: NodeId.make("task-1") },
    });
    expect(promachosTurnItemDisposition(wake({}))).toBe("notice");
    expect(
      promachosTurnItemDisposition(wake({ summary: 'Delegated task "Fix CI" has a question' })),
    ).toBe("notice");
    expect(promachosTurnItemDisposition(wake({ summary: "Delegated task progress" }))).toBe("hide");
    // A title may hold U+2028, and the summary only counts on a task's own question wake.
    expect(
      promachosTurnItemDisposition(
        wake({ summary: 'Delegated task "Fix\u2028CI" has a question' }),
      ),
    ).toBe("notice");
    expect(
      promachosTurnItemDisposition(
        wake({ source: { kind: "monitor" }, summary: "Remote delegated task has a question" }),
      ),
    ).toBe("hide");
    expect(
      promachosTurnItemDisposition(wake({ outcome: "failed", summary: "Delegated task failed" })),
    ).toBe("hide");
  });
});

describe("promachosNoticeForTurnItem", () => {
  it("strips noisy delegated-task quotes and resolves a task target to its child thread", () => {
    expect(cleanPromachosNoticeLabel('Delegated task "Fix Promachos spacing" completed')).toBe(
      "Fix Promachos spacing · completed",
    );
    expect(cleanPromachosNoticeLabel("Subagent: Drafter: run checks")).toBe("Drafter: run checks");

    expect(
      resolvePromachosNoticeTarget({ subagentId: NodeId.make("task-2") }, [
        {
          id: NodeId.make("task-2"),
          childThreadId: ThreadId.make("resolved-child"),
          remoteChild: undefined,
        },
      ]),
    ).toEqual({ threadId: ThreadId.make("resolved-child"), environmentId: null });
  });

  it("keeps multi-task targets non-clickable regardless of subagent order", () => {
    const taskA = NodeId.make("task-a");
    const taskB = NodeId.make("task-b");
    const subA = { id: taskA, childThreadId: ThreadId.make("child-a"), remoteChild: undefined };
    const subB = { id: taskB, childThreadId: ThreadId.make("child-b"), remoteChild: undefined };

    // Defensive check on resolvePromachosNoticeTarget with multi-task targets in either order.
    const multiTarget = { taskIds: [taskA, taskB] };
    expect(resolvePromachosNoticeTarget(multiTarget, [subA, subB])).toBeNull();
    expect(resolvePromachosNoticeTarget(multiTarget, [subB, subA])).toBeNull();
  });

  it("does not link a fork notice back to the current thread", () => {
    const sourceThreadId = ThreadId.make("source-thread");
    const fromRun = promachosNoticeForTurnItem({
      ...base,
      type: "fork",
      title: "Forked from conversation",
      providerThreadId: undefined,
      source: { type: "run", threadId: sourceThreadId, runId: RunId.make("run-source") },
      targetThreadId: base.threadId,
    });
    expect(fromRun).toEqual({
      label: "Forked from conversation",
      tone: "neutral",
      target: { threadId: sourceThreadId },
    });

    const selfTarget = promachosNoticeForTurnItem({
      ...base,
      type: "fork",
      title: "Forked from conversation",
      providerThreadId: undefined,
      source: { type: "node", nodeId: NodeId.make("node-1") },
      targetThreadId: base.threadId,
    });
    expect(selfTarget).toEqual({ label: "Forked from conversation", tone: "neutral" });
    expect(selfTarget?.target).toBeUndefined();

    const otherFork = promachosNoticeForTurnItem({
      ...base,
      type: "fork",
      title: "Conversation fork",
      providerThreadId: undefined,
      source: { type: "node", nodeId: NodeId.make("node-1") },
      targetThreadId: ThreadId.make("child-fork"),
    });
    expect(otherFork).toEqual({
      label: "Conversation fork",
      tone: "neutral",
      target: { threadId: ThreadId.make("child-fork") },
    });
  });

  it("detects alert, tone and remoteChild changes in isPromachosNoticeEqual", () => {
    const remoteChild = {
      environmentId: "env-remote" as never,
      threadId: ThreadId.make("remote-child-1"),
      label: "bestia",
      availability: "current" as const,
    };
    const notice = {
      label: "Remote Drafter failed",
      tone: "failed" as const,
      target: { subagentId: NodeId.make("sub-remote"), remoteChild },
    };
    expect(isPromachosNoticeEqual(notice, { ...notice, target: { ...notice.target } })).toBe(true);
    expect(isPromachosNoticeEqual(notice, { ...notice, alert: true })).toBe(false);
    expect(isPromachosNoticeEqual(notice, { ...notice, tone: "completed" })).toBe(false);
    expect(
      isPromachosNoticeEqual(notice, {
        ...notice,
        target: { ...notice.target, remoteChild: { ...remoteChild, label: "rocky" } },
      }),
    ).toBe(false);
  });

  it("classifies system_notice with voiceCallReceipt as a clickable notice formatted as <title> · MM:SS", () => {
    const receipt = {
      callId: PromachosVoiceCallId.make("call-1"),
      title: "Morning sync",
      durationSeconds: 125,
      startedAt: "2026-12-10T04:00:00.000Z",
      endedAt: "2026-12-10T04:02:05.000Z",
      entryCount: 4,
    };
    const item: OrchestrationV2TurnItem = {
      ...base,
      type: "system_notice",
      level: "info",
      message: "Voice call ended",
      voiceCallReceipt: receipt,
    };
    expect(promachosTurnItemDisposition(item)).toBe("notice");
    const notice = promachosNoticeForTurnItem(item);
    expect(notice).toEqual({
      label: "Morning sync · 02:05",
      tone: "neutral",
      voiceCallReceipt: receipt,
    });
    expect(
      isPromachosNoticeEqual(notice ?? undefined, {
        ...notice!,
        voiceCallReceipt: { ...receipt, durationSeconds: 130 },
      }),
    ).toBe(false);
  });

  it("classifies completed send_to_user status lines as notices with kind tones and delegated task targets", () => {
    const cases = [
      { kind: "started", tone: "running" },
      { kind: "needs_you", tone: "warning" },
      { kind: "failed", tone: "failed" },
      { kind: "done", tone: "completed" },
      { kind: "changed", tone: "neutral" },
    ] as const;

    for (const { kind, tone } of cases) {
      const item: OrchestrationV2TurnItem = {
        ...base,
        type: "dynamic_tool",
        toolName: "mcp__t3-code__send_to_user",
        input: { message: `Status ${kind}`, status: { kind } },
        output: { statusLine: { kind, text: `Subagent: Status ${kind}` } },
      };
      expect(promachosTurnItemDisposition(item), kind).toBe("notice");
      expect(promachosNoticeForTurnItem(item), kind).toEqual({
        label: `Subagent: Status ${kind}`,
        tone,
      });
    }

    const withDelegatedTask: OrchestrationV2TurnItem = {
      ...base,
      type: "dynamic_tool",
      toolName: "mcp__t3-code__send_to_user",
      input: { message: "Fade fix is live", status: { kind: "done", job: "task-9" } },
      output: {
        statusLine: {
          kind: "done",
          text: "Fade fix is live",
          job: { kind: "delegated_task", id: "task-9" },
        },
      },
    };
    expect(promachosNoticeForTurnItem(withDelegatedTask)).toEqual({
      label: "Fade fix is live",
      tone: "completed",
      target: { subagentId: NodeId.make("task-9") },
    });

    const runningStatus: OrchestrationV2TurnItem = {
      ...withDelegatedTask,
      status: "running",
    };
    expect(promachosTurnItemDisposition(runningStatus)).toBe("hide");
    expect(promachosNoticeForTurnItem(runningStatus)).toBeNull();

    const erroredStatus: OrchestrationV2TurnItem = {
      ...withDelegatedTask,
      output: { isError: true, statusLine: { kind: "done", text: "Ignored" } },
    };
    expect(promachosTurnItemDisposition(erroredStatus)).toBe("hide");
  });
});

describe("promachosStartsTimeGroup", () => {
  // Local wall-clock times, so the day boundary holds in any timezone.
  const local = (day: number, hour: number, minute: number) =>
    // @effect-diagnostics-next-line globalDate:off -- a local wall-clock fixture.
    new Date(2026, 0, day, hour, minute).getTime();

  it("starts a group on the first row, after an hour's pause, and across local midnight", () => {
    expect(promachosStartsTimeGroup(Number.NEGATIVE_INFINITY, local(1, 12, 0))).toBe(true);
    expect(promachosStartsTimeGroup(local(1, 12, 0), local(1, 12, 59))).toBe(false);
    expect(promachosStartsTimeGroup(local(1, 12, 0), local(1, 13, 0))).toBe(true);
    expect(promachosStartsTimeGroup(local(1, 23, 50), local(2, 0, 10))).toBe(true);
    expect(promachosStartsTimeGroup(local(2, 0, 10), local(2, 0, 20))).toBe(false);
  });
});
