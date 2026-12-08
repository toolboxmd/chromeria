import {
  CheckpointId,
  CheckpointScopeId,
  ContextHandoffId,
  MessageId,
  NodeId,
  PlanId,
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

import { promachosTurnItemDisposition } from "./items.ts";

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

  it("keeps system_notice only when mcpSignIn is active with a providerThreadId, and emits notice otherwise", () => {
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
    expect(promachosTurnItemDisposition(withoutProviderThread)).toBe("notice");
    expect(promachosTurnItemDisposition(plainNotice)).toBe("notice");
  });

  it("keeps failed compaction and emits notice for non-failed compaction", () => {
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
    expect(promachosTurnItemDisposition(completed)).toBe("notice");
    expect(promachosTurnItemDisposition(running)).toBe("notice");
  });

  it("classifies subagent, handoff, notification, and fork as notice", () => {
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
        type: "notification",
        source: { kind: "system" },
        outcome: "completed",
        summary: "Done",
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
