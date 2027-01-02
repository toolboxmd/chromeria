import {
  CheckpointId,
  CheckpointScopeId,
  ContextHandoffId,
  MessageId,
  NodeId,
  PlanId,
  ProviderThreadId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { PromachosVoiceCallId } from "@t3tools/contracts/promachosVoice";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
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

  it("keeps a received mail card", () => {
    const item: OrchestrationV2TurnItem = {
      ...base,
      type: "inbound_message",
      title: "Mail",
      inboundMessage: {
        channel: "mail",
        envelope: {
          from: "vendor@example.org",
          to: "me@example.org",
          cc: "",
          subject: "Invoice",
          body: "Please pay.",
          receivedAt: null,
          sourceMessageId: null,
          attachments: [],
        },
      },
    };
    expect(promachosTurnItemDisposition(item)).toBe("keep");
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

  it("classifies handoff, fork, subagent, and notification items as notice", () => {
    const noticeItems: ReadonlyArray<OrchestrationV2TurnItem> = [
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

  it("hides technical tool, reasoning, approval, user input, checkpoint, interrupt request, and command notification items", () => {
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
      // Contracts decode the legacy background_command source to command.
      {
        ...base,
        type: "notification",
        source: { kind: "command" },
        outcome: "failed",
        summary: "Command /bin/zsh -lc 'sleep 60' exited with code 130",
      },
    ];

    for (const item of hiddenItems) {
      expect(promachosTurnItemDisposition(item), item.type).toBe("hide");
    }
  });
});

describe("promachosNoticeForTurnItem", () => {
  it("strips noisy delegated-task quotes and maps outcomes to semantic tones and targets", () => {
    expect(cleanPromachosNoticeLabel('Delegated task "Fix Promachos spacing" completed')).toBe(
      "Fix Promachos spacing · completed",
    );
    expect(cleanPromachosNoticeLabel("Subagent: Drafter: run checks")).toBe("Drafter: run checks");

    const completed = promachosNoticeForTurnItem({
      ...base,
      type: "notification",
      source: {
        kind: "delegated_task",
        taskIds: [NodeId.make("task-1")],
        childThreadId: ThreadId.make("child-1"),
      },
      outcome: "completed",
      summary: 'Delegated task "Fix Promachos spacing" completed',
    });
    expect(completed).toEqual({
      label: "Fix Promachos spacing · completed",
      tone: "completed",
      agent: true,
      target: {
        threadId: ThreadId.make("child-1"),
        subagentId: NodeId.make("task-1"),
        taskIds: [NodeId.make("task-1")],
      },
    });

    const failed = promachosNoticeForTurnItem({
      ...base,
      type: "notification",
      source: { kind: "delegated_task", taskIds: [NodeId.make("task-2")] },
      outcome: "failed",
      summary: 'Delegated task "Run tests" failed',
    });
    expect(failed).toEqual({
      label: "Run tests · failed",
      tone: "failed",
      agent: true,
      target: {
        subagentId: NodeId.make("task-2"),
        taskIds: [NodeId.make("task-2")],
      },
    });

    expect(
      resolvePromachosNoticeTarget(failed?.target, [
        {
          id: NodeId.make("task-2"),
          childThreadId: ThreadId.make("resolved-child"),
          remoteChild: undefined,
        },
      ]),
    ).toEqual({ threadId: ThreadId.make("resolved-child"), environmentId: null });
  });

  it("keeps multi-task Run group completion notices non-clickable regardless of subagent order", () => {
    const taskA = NodeId.make("task-a");
    const taskB = NodeId.make("task-b");
    const subA = { id: taskA, childThreadId: ThreadId.make("child-a"), remoteChild: undefined };
    const subB = { id: taskB, childThreadId: ThreadId.make("child-b"), remoteChild: undefined };

    const aggregate = promachosNoticeForTurnItem({
      ...base,
      type: "notification",
      source: {
        kind: "delegated_task",
        taskIds: [taskA, taskB],
        childThreadId: ThreadId.make("child-a"),
      },
      outcome: "completed",
      summary: "Run group completed",
    });
    expect(aggregate).toEqual({ label: "Run group completed", tone: "completed", agent: true });
    expect(aggregate?.target).toBeUndefined();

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

  it("preserves remoteChild on subagent notices and detects tone/target changes in isPromachosNoticeEqual", () => {
    const remoteChild = {
      environmentId: "env-remote" as never,
      threadId: ThreadId.make("remote-child-1"),
      label: "bestia",
      availability: "current" as const,
    };
    const running = promachosNoticeForTurnItem({
      ...base,
      status: "running",
      type: "subagent",
      title: "Remote Drafter",
      subagentId: NodeId.make("sub-remote"),
      origin: "app_owned",
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: ProviderInstanceId.make("provider-1"),
      childThreadId: null,
      remoteChild,
      prompt: "Run checks",
      result: null,
    });
    const completed = promachosNoticeForTurnItem({
      ...base,
      status: "completed",
      type: "subagent",
      title: "Remote Drafter",
      subagentId: NodeId.make("sub-remote"),
      origin: "app_owned",
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: ProviderInstanceId.make("provider-1"),
      childThreadId: null,
      remoteChild,
      prompt: "Run checks",
      result: null,
    });
    expect(running?.target?.remoteChild).toEqual(remoteChild);
    expect(running).toMatchObject({ tone: "running", agent: true });
    expect(completed).toMatchObject({ tone: "completed", agent: true });
    expect(isPromachosNoticeEqual(running ?? undefined, completed ?? undefined)).toBe(false);
    expect(isPromachosNoticeEqual(completed ?? undefined, { ...completed! })).toBe(true);
  });

  it("marks only agent work as agent notices, whatever the outcome or target", () => {
    const notification = (
      source: Extract<OrchestrationV2TurnItem, { type: "notification" }>["source"],
      outcome: "completed" | "failed" | "cancelled" | "updated" = "completed",
    ) =>
      promachosNoticeForTurnItem({
        ...base,
        type: "notification",
        source,
        outcome,
        summary: "Finished",
      });
    expect(notification({ kind: "subagent" })).toEqual({
      label: "Finished",
      tone: "completed",
      agent: true,
    });
    expect(notification({ kind: "delegated_task", taskIds: [] }, "cancelled")).toEqual({
      label: "Finished",
      tone: "warning",
      agent: true,
    });
    for (const source of [
      { kind: "command" },
      { kind: "monitor" },
      { kind: "background_task" },
      { kind: "system" },
    ] as const) {
      expect(notification(source, "failed")?.agent).toBeUndefined();
    }
    expect(
      promachosNoticeForTurnItem({
        ...base,
        type: "system_notice",
        level: "error",
        message: "Provider failed",
      })?.agent,
    ).toBeUndefined();
    const agentNotice = notification({ kind: "subagent" })!;
    const { agent: _agent, ...plain } = agentNotice;
    expect(isPromachosNoticeEqual(agentNotice, plain)).toBe(false);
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
});

describe("promachosStartsTimeGroup", () => {
  // Local wall-clock times, so the day boundary holds in any timezone.
  const local = (day: number, hour: number, minute: number) =>
    // oxlint-disable-next-line effecttsgo/global-date -- a local wall-clock fixture.
    new Date(2026, 0, day, hour, minute).getTime();

  it("starts a group on the first row, after an hour's pause, and across local midnight", () => {
    expect(promachosStartsTimeGroup(Number.NEGATIVE_INFINITY, local(1, 12, 0))).toBe(true);
    expect(promachosStartsTimeGroup(local(1, 12, 0), local(1, 12, 59))).toBe(false);
    expect(promachosStartsTimeGroup(local(1, 12, 0), local(1, 13, 0))).toBe(true);
    expect(promachosStartsTimeGroup(local(1, 23, 50), local(2, 0, 10))).toBe(true);
    expect(promachosStartsTimeGroup(local(2, 0, 10), local(2, 0, 20))).toBe(false);
  });
});
