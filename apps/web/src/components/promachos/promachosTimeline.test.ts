import {
  MessageId,
  PlanId,
  ProviderThreadId,
  RunId,
  RunAttemptId,
  NodeId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProjectedTurnItem,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";
import { deriveTimelineEntriesFromVisibleTurnItems, type TimelineEntry } from "../../session-logic";
import {
  computeStableMessagesTimelineRows,
  deriveMessagesTimelineRows,
  type MessagesTimelineRow,
} from "../chat/MessagesTimeline.logic";
import {
  PROMACHOS_NOTICE_ROW_PREFIX,
  PROMACHOS_STATUS_ROW_ID,
  PROMACHOS_TIME_ROW_PREFIX,
  PROMACHOS_TYPING_ROW_ID,
  derivePromachosTimelineRunFacts,
  promachosTimelineDisclosures,
  promachosTimelineRows,
} from "./promachosTimeline";
import { NO_REPLY_MARKER } from "@t3tools/shared/noReply";

const at = (n: number) => `2026-01-01T00:00:${String(n).padStart(2, "0")}Z`;
function message(
  id: string,
  role: "user" | "assistant",
  n: number,
  runId: RunId | null = null,
): TimelineEntry {
  return {
    id,
    kind: "message",
    createdAt: at(n),
    message: {
      id: MessageId.make(id),
      role,
      text: id,
      runId,
      createdAt: at(n),
      updatedAt: at(n),
      streaming: false,
    },
  };
}
function chat(input: Parameters<typeof deriveMessagesTimelineRows>[0]) {
  const disclosures = promachosTimelineDisclosures(input);
  return promachosTimelineRows(
    deriveMessagesTimelineRows({
      ...input,
      expandedRunIds: disclosures.runs,
      expandedAttemptIds: disclosures.attempts,
      expandedWorkGroupIds: disclosures.workGroups,
    }),
  );
}
const base = {
  latestRun: null,
  isWorking: false,
  turnDiffSummaries: [],
  supportsConversationRollback: false,
};
describe("Promachos V2 timeline", () => {
  it("keeps imported runless interim replies and native completed-run replies unfolded", () => {
    const runId = RunId.make("native");
    const timelineEntries = [
      message("prompt", "user", 0),
      message("interim", "assistant", 2),
      {
        id: "tool",
        kind: "work" as const,
        createdAt: at(3),
        entry: {
          id: "tool",
          createdAt: at(3),
          runId: null,
          label: "Ran git",
          tone: "tool" as const,
        },
      },
      message("answer", "assistant", 4),
      message("native-prompt", "user", 5, runId),
      message("native-interim", "assistant", 6, runId),
      message("native-answer", "assistant", 8, runId),
    ];
    const input = {
      ...base,
      timelineEntries,
      latestRun: { runId, status: "completed" as const, startedAt: at(5), completedAt: at(8) },
    };
    const rows = chat(input);
    expect(rows.filter((row) => row.kind === "message").map((row) => row.message.text)).toEqual([
      "prompt",
      "interim",
      "answer",
      "native-prompt",
      "native-interim",
      "native-answer",
    ]);
    expect(rows.some((row) => row.kind === "turn-fold" || row.kind === "work")).toBe(false);
  });
  it("preserves superseded attempt replies rather than silently dropping them", () => {
    const runId = RunId.make("retry");
    const old = {
      id: RunAttemptId.make("old"),
      runId,
      attemptOrdinal: 1,
      rootNodeId: NodeId.make("old-root"),
      status: "superseded" as const,
      completedAt: DateTime.makeUnsafe(at(2)),
    };
    const current = {
      ...old,
      id: RunAttemptId.make("current"),
      attemptOrdinal: 2,
      status: "running" as const,
      completedAt: null,
    };
    const entries = [
      { ...message("prompt", "user", 0, runId), attempt: old },
      { ...message("old-reply", "assistant", 2, runId), attempt: old },
      { ...message("steer", "user", 3, runId), attempt: current },
      { ...message("current-reply", "assistant", 5, runId), attempt: current },
    ];
    const rows = chat({
      ...base,
      timelineEntries: entries,
      latestRun: { runId, status: "running", startedAt: at(0), completedAt: null },
    });
    expect(rows.filter((row) => row.kind === "message").map((row) => row.message.text)).toContain(
      "old-reply",
    );
    expect(rows.some((row) => row.kind === "attempt-fold")).toBe(false);
  });
  it.each(["provider_error", "usage_limit"] as const)(
    "keeps real projected %s notices visible outside technical work",
    (failureClass) => {
      const now = DateTime.makeUnsafe(at(3));
      const error = {
        id: TurnItemId.make("error"),
        threadId: ThreadId.make("chat"),
        runId: RunId.make("failed"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "failed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "error",
        failure: { class: failureClass, message: "Provider stopped", code: null, retryable: false },
      } satisfies OrchestrationV2TurnItem;
      const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
        visibleTurnItems: [
          {
            item: error,
            position: 0,
            visibility: "local",
            sourceThreadId: error.threadId,
            sourceItemId: error.id,
          },
        ],
        optimisticMessages: [],
      });
      const rows = chat({ ...base, timelineEntries }).filter(
        (row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX),
      );
      expect(rows).toHaveLength(1);
      expect(rows[0]).toMatchObject({
        kind: "work",
        groupedEntries: [{ projectedItem: { item: error } }],
      });
    },
  );
  it("preserves outputs while collapsing active technical work", () => {
    const outputRows = [
      { kind: "html-render", id: "html", createdAt: at(1) },
      { kind: "mcp-app", id: "app", createdAt: at(2) },
    ] as MessagesTimelineRow[];
    const rows = promachosTimelineRows([
      ...outputRows,
      { kind: "thinking", id: "thought", createdAt: null, label: "Reading the manifest" },
      { kind: "working", id: "work", createdAt: null },
    ]);
    expect(rows.map((row) => row.id)).toEqual([
      `${PROMACHOS_TIME_ROW_PREFIX}html`,
      "html",
      "app",
      PROMACHOS_STATUS_ROW_ID,
    ]);
    expect(rows.at(-1)).toMatchObject({ kind: "thinking", label: "Reading the manifest" });
    expect(promachosTimelineRows(outputRows).map((row) => row.id)).toEqual([
      `${PROMACHOS_TIME_ROW_PREFIX}html`,
      "html",
      "app",
    ]);
  });
  it("holds his reply back while it is written, showing the typing status instead", () => {
    const rows = promachosTimelineRows([
      {
        kind: "message",
        id: "reply",
        createdAt: at(1),
        message: {
          id: MessageId.make("reply"),
          role: "assistant",
          text: "Half a rep",
          runId: null,
          createdAt: at(1),
          updatedAt: at(1),
          streaming: true,
        },
        showAssistantMeta: false,
        showAssistantCopyButton: false,
        assistantCopyStreaming: true,
      } as MessagesTimelineRow,
    ]);
    expect(rows.map((row) => row.id)).toEqual([PROMACHOS_TYPING_ROW_ID]);
  });
  it("starts a new group under a time line after an hour's pause or a new calendar day", () => {
    const row = (id: string, createdAt: string) =>
      ({ kind: "html-render", id, createdAt }) as MessagesTimelineRow;
    // Local wall-clock times, so the day boundary holds in any timezone.
    const local = (day: number, hour: number, minute: number) =>
      new Date(2026, 0, day, hour, minute).toISOString();
    const rows = promachosTimelineRows([
      row("a", local(1, 8, 0)),
      row("b", local(1, 8, 30)),
      row("c", local(1, 10, 0)),
      row("d", local(1, 23, 50)),
      { kind: "keep-warm", id: "warm", createdAt: local(1, 23, 55), label: "Cache kept warm" },
      row("e", local(2, 0, 10)),
      row("f", local(2, 0, 20)),
    ]);
    expect(rows.map((entry) => entry.id)).toEqual([
      `${PROMACHOS_TIME_ROW_PREFIX}a`,
      "a",
      "b",
      `${PROMACHOS_TIME_ROW_PREFIX}c`,
      "c",
      `${PROMACHOS_TIME_ROW_PREFIX}d`,
      "d",
      `${PROMACHOS_TIME_ROW_PREFIX}e`,
      "e",
      "f",
    ]);
  });
  it("hides a real projected system notice", () => {
    const now = DateTime.makeUnsafe(at(3));
    const notice = {
      id: TurnItemId.make("notice"),
      threadId: ThreadId.make("chat"),
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      type: "system_notice",
      message: "Updated 3 routines",
    } satisfies OrchestrationV2TurnItem;
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [
        {
          item: notice,
          position: 0,
          visibility: "local",
          sourceThreadId: notice.threadId,
          sourceItemId: notice.id,
        },
      ],
      optimisticMessages: [],
    });
    const rows = chat({ ...base, timelineEntries }).filter(
      (row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX),
    );
    expect(rows).toEqual([]);
  });

  it("keeps interactive request cards, mcpSignIn notices, sent-message, and run_interrupt_result", () => {
    const now = DateTime.makeUnsafe(at(5));
    const projected = (item: OrchestrationV2TurnItem): OrchestrationV2ProjectedTurnItem => ({
      item,
      position: 0,
      visibility: "local",
      sourceThreadId: item.threadId,
      sourceItemId: item.id,
    });
    const baseItem = {
      threadId: ThreadId.make("chat"),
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
    const secretEvent: MessagesTimelineRow = {
      kind: "event",
      id: "secret-event",
      createdAt: at(1),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("secret-1"),
        type: "secret_request",
        label: "API Key",
        reason: "Deploy",
        secretStatus: "pending",
      }),
    };
    const feedbackEvent: MessagesTimelineRow = {
      kind: "event",
      id: "feedback-event",
      createdAt: at(2),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("feedback-1"),
        type: "feedback_request",
        preview: {
          kind: "bug",
          subject: "Issue",
          expected: "Works",
          actual: "Broken",
          workaround: "None",
          trace: null,
        },
        feedbackStatus: "pending",
      }),
    };
    const handoffEvent: MessagesTimelineRow = {
      kind: "event",
      id: "handoff-event",
      createdAt: at(3),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("handoff-1"),
        type: "handoff_request",
        handoffStatus: "pending",
      }),
    };
    const linkEvent: MessagesTimelineRow = {
      kind: "event",
      id: "link-event",
      createdAt: at(4),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("link-1"),
        type: "link_request",
        reason: "Link host",
        linkStatus: "pending",
      }),
    };
    const mcpSignInEvent: MessagesTimelineRow = {
      kind: "event",
      id: "mcp-signin-event",
      createdAt: at(5),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("signin-1"),
        providerThreadId: ProviderThreadId.make("pt-1"),
        type: "system_notice",
        message: "Sign in to Linear",
        mcpSignIn: { server: "linear" },
      }),
    };
    const sentRow: MessagesTimelineRow = {
      kind: "sent-message",
      id: "sent-1",
      createdAt: at(6),
      text: "Here is an update",
    };
    const interruptRow: MessagesTimelineRow = {
      kind: "event",
      id: "interrupt-1",
      createdAt: at(7),
      projectedItem: projected({
        ...baseItem,
        id: TurnItemId.make("interrupt-item"),
        type: "run_interrupt_result",
        message: "Stopped",
      }),
    };

    const rows = promachosTimelineRows([
      secretEvent,
      feedbackEvent,
      handoffEvent,
      linkEvent,
      mcpSignInEvent,
      sentRow,
      interruptRow,
    ]).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(rows.map((row) => row.id)).toEqual([
      "secret-event",
      "feedback-event",
      "handoff-event",
      "link-event",
      "mcp-signin-event",
      "sent-1",
      "interrupt-1",
    ]);
  });

  it("keeps thread_created once without duplicating a resourceSummary event and its work entry", () => {
    const now = DateTime.makeUnsafe(at(5));
    const threadCreatedItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("tc-1"),
      threadId: ThreadId.make("chat"),
      runId: RunId.make("run-1"),
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: "Launched thread",
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      type: "thread_created",
      targetThreadId: ThreadId.make("child-1"),
      targetRunId: null,
      targetProviderInstanceId: ProviderInstanceId.make("provider-1"),
      targetModel: "gpt-5",
    };
    const projected: OrchestrationV2ProjectedTurnItem = {
      item: threadCreatedItem,
      position: 0,
      visibility: "local",
      sourceThreadId: threadCreatedItem.threadId,
      sourceItemId: threadCreatedItem.id,
    };
    const summaryEvent: MessagesTimelineRow = {
      kind: "event",
      id: "tc-summary",
      createdAt: at(5),
      projectedItem: projected,
      resourceSummary: true,
    };
    const duplicateWork: MessagesTimelineRow = {
      kind: "work",
      id: "tc-work",
      createdAt: at(5),
      isExpandedToolGroup: false,
      groupedEntries: [
        {
          id: "tc-work-entry",
          createdAt: at(5),
          runId: RunId.make("run-1"),
          label: "Launched thread",
          tone: "info",
          itemType: "thread_created",
          projectedItem: projected,
        },
      ],
    };

    const deduped = promachosTimelineRows([duplicateWork, summaryEvent]).filter(
      (row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX),
    );
    expect(deduped.map((row) => row.id)).toEqual(["tc-summary"]);

    const workOnly = promachosTimelineRows([duplicateWork]).filter(
      (row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX),
    );
    expect(workOnly.map((row) => row.id)).toEqual(["tc-work"]);
  });

  it("handles active, failed, and completed context-compaction rows", () => {
    const completedRows = promachosTimelineRows([
      {
        kind: "context-compaction",
        id: "compact-done",
        createdAt: at(1),
        label: "Context compacted",
        title: "Context compacted after 1h idle",
        compacted: true,
        tokenCounts: null,
        active: false,
      },
      {
        kind: "context-compaction",
        id: "compact-fail",
        createdAt: at(2),
        label: "Compaction failed",
        tokenCounts: null,
        active: false,
        failed: true,
        failure: "Timeout",
      },
      {
        kind: "context-compaction",
        id: "compact-live",
        createdAt: at(3),
        label: "Compacting context",
        tokenCounts: null,
        active: true,
      },
    ]).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(completedRows).toEqual([
      expect.objectContaining({
        kind: "context-compaction",
        id: "compact-fail",
        failed: true,
      }),
      expect.objectContaining({
        kind: "thinking",
        id: PROMACHOS_STATUS_ROW_ID,
        label: "Compacting context",
      }),
    ]);
  });

  it("renders a grouped subagent event as clean inline notices with child targets", () => {
    const now = DateTime.makeUnsafe(at(5));
    const sub = (id: string, title: string): OrchestrationV2ProjectedTurnItem => ({
      item: {
        id: TurnItemId.make(id),
        threadId: ThreadId.make("chat"),
        runId: RunId.make("run-1"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "subagent",
        subagentId: NodeId.make(id),
        origin: "app_owned",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: ProviderInstanceId.make("provider-1"),
        childThreadId: ThreadId.make(`child-${id}`),
        prompt: "Do work",
        result: null,
      },
      position: 0,
      visibility: "local",
      sourceThreadId: ThreadId.make("chat"),
      sourceItemId: TurnItemId.make(id),
    });
    const first = sub("sub-1", "Drafter: fix build");
    const second = sub("sub-2", "Drafter: run tests");
    const rows = promachosTimelineRows([
      {
        kind: "event",
        id: "sub-group",
        createdAt: at(5),
        projectedItem: first,
        subagents: [first, second],
      },
    ]).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(rows).toEqual([
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}sub-1`,
        label: "Drafter: fix build",
        promachosNotice: {
          label: "Drafter: fix build",
          tone: "completed",
          agent: true,
          target: {
            threadId: ThreadId.make("child-sub-1"),
            environmentId: null,
            subagentId: NodeId.make("sub-1"),
          },
        },
      }),
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}sub-2`,
        label: "Drafter: run tests",
        promachosNotice: {
          label: "Drafter: run tests",
          tone: "completed",
          agent: true,
          target: {
            threadId: ThreadId.make("child-sub-2"),
            environmentId: null,
            subagentId: NodeId.make("sub-2"),
          },
        },
      }),
    ]);
  });

  it("keeps untitled provider-native subagent events visible with a fallback label and child target", () => {
    const now = DateTime.makeUnsafe(at(5));
    const untitled: OrchestrationV2ProjectedTurnItem = {
      item: {
        id: TurnItemId.make("sub-untitled"),
        threadId: ThreadId.make("chat"),
        runId: RunId.make("run-1"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "subagent",
        subagentId: NodeId.make("sub-untitled"),
        origin: "provider_native",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: ProviderInstanceId.make("provider-1"),
        childThreadId: ThreadId.make("child-native"),
        prompt: "Inspect files",
        result: null,
      },
      position: 0,
      visibility: "local",
      sourceThreadId: ThreadId.make("chat"),
      sourceItemId: TurnItemId.make("sub-untitled"),
    };
    const rows = promachosTimelineRows(
      [
        {
          kind: "event",
          id: "sub-event",
          createdAt: at(5),
          projectedItem: untitled,
        },
      ],
      { subagentFallbackLabel: "Subagent" },
    ).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(rows).toEqual([
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}sub-event`,
        label: "Subagent",
        promachosNotice: {
          label: "Subagent",
          tone: "completed",
          agent: true,
          target: {
            threadId: ThreadId.make("child-native"),
            environmentId: null,
            subagentId: NodeId.make("sub-untitled"),
          },
        },
      }),
    ]);
  });

  it("propagates live subagent status transitions through computeStableMessagesTimelineRows", () => {
    const now = DateTime.makeUnsafe(at(5));
    const makeSub = (status: "running" | "completed"): OrchestrationV2ProjectedTurnItem => ({
      item: {
        id: TurnItemId.make("sub-live"),
        threadId: ThreadId.make("chat"),
        runId: RunId.make("run-1"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status,
        title: "Drafter: build",
        startedAt: now,
        completedAt: status === "completed" ? now : null,
        updatedAt: now,
        type: "subagent",
        subagentId: NodeId.make("sub-live"),
        origin: "provider_native",
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: ProviderInstanceId.make("provider-1"),
        childThreadId: ThreadId.make("child-live"),
        prompt: "Build project",
        result: null,
      },
      position: 0,
      visibility: "local",
      sourceThreadId: ThreadId.make("chat"),
      sourceItemId: TurnItemId.make("sub-live"),
    });

    const firstRows = promachosTimelineRows([
      { kind: "event", id: "sub-live-row", createdAt: at(5), projectedItem: makeSub("running") },
    ]);
    const stable1 = computeStableMessagesTimelineRows(firstRows, { byId: new Map(), result: [] });

    const secondRows = promachosTimelineRows([
      { kind: "event", id: "sub-live-row", createdAt: at(5), projectedItem: makeSub("completed") },
    ]);
    const stable2 = computeStableMessagesTimelineRows(secondRows, stable1);

    const noticeRow = stable2.result.find(
      (row) => row.id === `${PROMACHOS_NOTICE_ROW_PREFIX}sub-live-row`,
    );
    expect(noticeRow).toMatchObject({
      kind: "thinking",
      label: "Drafter: build",
      promachosNotice: expect.objectContaining({ tone: "completed" }),
    });
  });

  it("preserves errors and subagent/notification/handoff notices in order inside a mixed work row, while hiding system_notice and compaction", () => {
    const rows = promachosTimelineRows([
      {
        kind: "work",
        id: "mixed-work",
        createdAt: at(5),
        isExpandedToolGroup: false,
        groupedEntries: [
          {
            id: "err-1",
            createdAt: at(5),
            runId: RunId.make("run-1"),
            label: "Provider error",
            tone: "error",
            itemType: "error",
          },
          ...(["subagent", "notification", "system_notice", "compaction"] as const).map(
            (itemType) => ({
              id: `wake-${itemType}`,
              createdAt: at(5),
              runId: RunId.make("run-1"),
              label: "Delegated task finished",
              tone: "info" as const,
              itemType,
            }),
          ),
          {
            id: "notice-1",
            createdAt: at(6),
            runId: RunId.make("run-1"),
            label: "Switched provider",
            tone: "info",
            itemType: "handoff",
          },
        ],
      },
    ]).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(rows).toEqual([
      expect.objectContaining({
        kind: "work",
        id: "mixed-work",
        groupedEntries: [expect.objectContaining({ id: "err-1" })],
      }),
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}wake-subagent`,
        label: "Delegated task finished",
      }),
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}wake-notification`,
        label: "Delegated task finished",
      }),
      expect.objectContaining({
        kind: "thinking",
        id: `${PROMACHOS_NOTICE_ROW_PREFIX}notice-1`,
        label: "Switched provider",
      }),
    ]);
  });

  it("resolves human-readable live work labels instead of raw MCP tool names", () => {
    const entry = {
      id: "live-secret",
      createdAt: at(5),
      runId: RunId.make("run-1"),
      label: "mcp__t3-code__request_secret",
      toolTitle: "mcp__t3-code__request_secret",
      tone: "tool" as const,
      itemType: "dynamic_tool" as const,
      toolLifecycleStatus: "inProgress" as const,
      structuredPayload: {
        id: TurnItemId.make("dt-1"),
        threadId: ThreadId.make("chat"),
        runId: RunId.make("run-1"),
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "running" as const,
        title: null,
        startedAt: DateTime.makeUnsafe(at(5)),
        completedAt: null,
        updatedAt: DateTime.makeUnsafe(at(5)),
        type: "dynamic_tool" as const,
        toolName: "mcp__t3-code__request_secret",
        input: { label: "API Key" },
      },
    };
    const rows = promachosTimelineRows([
      {
        kind: "work-live",
        id: "live-row",
        createdAt: at(5),
        entry,
        groupedEntries: [entry],
        groupId: "work-group:live-row",
        expanded: false,
        active: true,
      },
    ]);

    expect(rows).toEqual([
      expect.objectContaining({
        kind: "thinking",
        id: PROMACHOS_STATUS_ROW_ID,
        label: "Asking for a secret",
      }),
    ]);
  });

  it("keeps thread_created visible through the real pipeline even when grouped with tool work and no final reply", () => {
    const runId = RunId.make("run-tc");
    const threadId = ThreadId.make("chat");
    const t1 = DateTime.makeUnsafe(at(1));
    const t2 = DateTime.makeUnsafe(at(2));
    const t3 = DateTime.makeUnsafe(at(3));
    const userItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("u-tc"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: t1,
      completedAt: t1,
      updatedAt: t1,
      type: "user_message",
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make("msg-u-tc"),
      inputIntent: "turn_start",
      text: "Launch a thread",
      attachments: [],
    };
    const toolItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("tool-tc"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 2,
      status: "completed",
      title: null,
      startedAt: t2,
      completedAt: t2,
      updatedAt: t2,
      type: "dynamic_tool",
      toolName: "mcp__t3-code__t3_thread_launch",
      input: { title: "Child" },
    };
    const threadCreatedItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("created-tc"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 3,
      status: "completed",
      title: "Launched thread",
      startedAt: t3,
      completedAt: t3,
      updatedAt: t3,
      type: "thread_created",
      targetThreadId: ThreadId.make("child-tc"),
      targetRunId: null,
      targetProviderInstanceId: ProviderInstanceId.make("provider-1"),
      targetModel: "gpt-5",
    };
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [userItem, toolItem, threadCreatedItem].map((item, position) => ({
        item,
        position,
        visibility: "local" as const,
        sourceThreadId: item.threadId,
        sourceItemId: item.id,
      })),
      optimisticMessages: [],
    });
    const rows = chat({
      ...base,
      timelineEntries,
      latestRun: { runId, status: "interrupted", startedAt: at(1), completedAt: at(3) },
    }).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    const keptCreated = rows.filter(
      (row) =>
        (row.kind === "event" && row.projectedItem.item.id === threadCreatedItem.id) ||
        (row.kind === "work" &&
          row.groupedEntries.some(
            (entry) => entry.projectedItem?.item.id === threadCreatedItem.id,
          )),
    );
    expect(keptCreated).toHaveLength(1);
  });

  it("keeps real projected mcpSignIn system_notice visible when grouped with tool work", () => {
    const runId = RunId.make("run-mcp");
    const threadId = ThreadId.make("chat");
    const t1 = DateTime.makeUnsafe(at(1));
    const t2 = DateTime.makeUnsafe(at(2));
    const t3 = DateTime.makeUnsafe(at(3));
    const userItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("u-mcp"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: t1,
      completedAt: t1,
      updatedAt: t1,
      type: "user_message",
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make("msg-u-mcp"),
      inputIntent: "turn_start",
      text: "Connect Linear",
      attachments: [],
    };
    const toolItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("tool-mcp"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 2,
      status: "completed",
      title: null,
      startedAt: t2,
      completedAt: t2,
      updatedAt: t2,
      type: "dynamic_tool",
      toolName: "mcp__linear__list_issues",
      input: {},
    };
    const mcpSignInItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("signin-mcp"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: ProviderThreadId.make("pt-mcp"),
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 3,
      status: "completed",
      title: null,
      startedAt: t3,
      completedAt: t3,
      updatedAt: t3,
      type: "system_notice",
      message: "Sign in to Linear",
      mcpSignIn: { server: "linear" },
    };
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [userItem, toolItem, mcpSignInItem].map((item, position) => ({
        item,
        position,
        visibility: "local" as const,
        sourceThreadId: item.threadId,
        sourceItemId: item.id,
      })),
      optimisticMessages: [],
    });
    const rows = chat({
      ...base,
      timelineEntries,
      latestRun: { runId, status: "completed", startedAt: at(1), completedAt: at(3) },
    }).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(
      rows.some(
        (row) =>
          row.kind === "work" &&
          row.groupedEntries.some((entry) => entry.projectedItem?.item.id === mcpSignInItem.id),
      ),
    ).toBe(true);
  });

  it("hides exact marker and streaming prefixes on wake runs, but keeps user, failed send_to_user, attachment, and cold-page markers", () => {
    const threadId = ThreadId.make("thread-no-reply");
    const t = (sec: number) => DateTime.makeUnsafe(at(sec));
    const itemBase = (runId: RunId, ordinal: number, sec: number) => ({
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal,
      status: "completed" as const,
      title: null,
      startedAt: t(sec),
      completedAt: t(sec),
      updatedAt: t(sec),
    });

    const wakeRun = RunId.make("run-wake");
    const userRun = RunId.make("run-user");
    const failedSendRun = RunId.make("run-failed-send");
    const attachRun = RunId.make("run-attach");
    const streamRun = RunId.make("run-stream");

    const buildRows = (
      items: ReadonlyArray<OrchestrationV2TurnItem>,
      options?: {
        readonly hasMoreHistory?: boolean;
        readonly historyGaps?: ReadonlyArray<{
          readonly seamItemId: string;
          readonly ordinal: number;
        }>;
      },
    ) => {
      const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
        visibleTurnItems: items.map((item, position) => ({
          item,
          position,
          visibility: "local" as const,
          sourceThreadId: threadId,
          sourceItemId: item.id,
        })),
        optimisticMessages: [],
      });
      const input = {
        ...base,
        timelineEntries,
        latestRun: null,
      };
      const disclosures = promachosTimelineDisclosures(input);
      const projected = deriveMessagesTimelineRows({
        ...input,
        expandedRunIds: disclosures.runs,
        expandedAttemptIds: disclosures.attempts,
        expandedWorkGroupIds: disclosures.workGroups,
      });
      const runFacts = derivePromachosTimelineRunFacts(timelineEntries, {
        hasMoreHistory: options?.hasMoreHistory,
        historyGaps: options?.historyGaps,
      });
      return promachosTimelineRows(projected, {
        runFacts,
        hasMoreHistory: options?.hasMoreHistory,
        historyGaps: options?.historyGaps,
      });
    };

    // 1. Wake run with exact marker is hidden completely (no bubble, no time header).
    const wakeHidden = buildRows([
      {
        ...itemBase(wakeRun, 1, 1),
        id: TurnItemId.make("wake-reply"),
        type: "assistant_message",
        messageId: MessageId.make("wake-reply"),
        text: `  ${NO_REPLY_MARKER}\n`,
        streaming: false,
      },
    ]);
    expect(wakeHidden).toEqual([]);

    // 2. Streaming prefix of marker suppresses typing indicator; diverging text shows it.
    for (const prefix of ["", "  ", "[", "[[no-", NO_REPLY_MARKER]) {
      const streamingPrefix = buildRows([
        {
          ...itemBase(streamRun, 1, 1),
          status: "running",
          id: TurnItemId.make("stream-reply"),
          type: "assistant_message",
          messageId: MessageId.make("stream-reply"),
          text: prefix,
          streaming: true,
        },
      ]);
      expect(streamingPrefix.map((row) => row.id)).not.toContain(PROMACHOS_TYPING_ROW_ID);
    }
    const streamingDiverged = buildRows([
      {
        ...itemBase(streamRun, 1, 1),
        status: "running",
        id: TurnItemId.make("stream-diverged"),
        type: "assistant_message",
        messageId: MessageId.make("stream-diverged"),
        text: "[Update] Build green",
        streaming: true,
      },
    ]);
    expect(streamingDiverged.map((row) => row.id)).toContain(PROMACHOS_TYPING_ROW_ID);

    // 3. User-started run, failed send_to_user (even collapsed), attachments, and cold-page unknown runHasUser are kept.
    const keptRows = buildRows(
      [
        {
          ...itemBase(RunId.make("run-cold-split"), 1, 1),
          id: TurnItemId.make("cold-reply"),
          type: "assistant_message",
          messageId: MessageId.make("cold-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(userRun, 2, 2),
          id: TurnItemId.make("user-prompt"),
          type: "user_message",
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("user-prompt"),
          inputIntent: "turn_start",
          text: "Status?",
          attachments: [],
        },
        {
          ...itemBase(userRun, 3, 3),
          id: TurnItemId.make("user-reply"),
          type: "assistant_message",
          messageId: MessageId.make("user-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(RunId.make("run-user-delegated"), 3, 3),
          id: TurnItemId.make("user-delegated-prompt"),
          type: "user_message",
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("user-delegated-prompt"),
          inputIntent: "turn_start",
          text: "Check the page in the background",
          attachments: [],
        },
        {
          ...itemBase(RunId.make("run-user-delegated"), 4, 4),
          id: TurnItemId.make("user-delegated-tool"),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__delegate_task",
          input: { task: "Check page" },
        },
        {
          ...itemBase(RunId.make("run-user-delegated"), 5, 5),
          id: TurnItemId.make("user-delegated-reply"),
          type: "assistant_message",
          messageId: MessageId.make("user-delegated-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(RunId.make("run-user-plan"), 6, 6),
          id: TurnItemId.make("user-plan-prompt"),
          type: "user_message",
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("user-plan-prompt"),
          inputIntent: "turn_start",
          text: "Propose a plan",
          attachments: [],
        },
        {
          ...itemBase(RunId.make("run-user-plan"), 7, 7),
          id: TurnItemId.make("user-plan-item"),
          type: "proposed_plan",
          planId: PlanId.make("plan-1"),
          markdown: "# Plan\n1. Ship it",
          streaming: false,
        },
        {
          ...itemBase(RunId.make("run-user-plan"), 8, 8),
          id: TurnItemId.make("user-plan-reply"),
          type: "assistant_message",
          messageId: MessageId.make("user-plan-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(RunId.make("run-user-deferred"), 9, 9),
          id: TurnItemId.make("user-deferred-prompt"),
          type: "user_message",
          createdBy: "user",
          creationSource: "web",
          messageId: MessageId.make("user-deferred-prompt"),
          inputIntent: "turn_start",
          text: "Do 200 steps",
          attachments: [],
        },
        {
          ...itemBase(RunId.make("run-user-deferred"), 10, 10),
          id: TurnItemId.make("user-deferred-cmd"),
          type: "command_execution",
          input: "pnpm test",
          deferredWork: {
            itemCount: 160,
            lastOrdinal: 170,
            cursor: "cursor-1",
          },
        },
        {
          ...itemBase(RunId.make("run-user-deferred"), 171, 11),
          id: TurnItemId.make("user-deferred-reply"),
          type: "assistant_message",
          messageId: MessageId.make("user-deferred-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(failedSendRun, 4, 4),
          status: "failed",
          id: TurnItemId.make("failed-send"),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: { message: "Important update" },
        },
        {
          ...itemBase(failedSendRun, 5, 5),
          id: TurnItemId.make("failed-send-reply"),
          type: "assistant_message",
          messageId: MessageId.make("failed-send-reply"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(attachRun, 6, 6),
          id: TurnItemId.make("attach-reply"),
          type: "assistant_message",
          messageId: MessageId.make("attach-reply"),
          text: NO_REPLY_MARKER,
          attachments: [
            {
              type: "image",
              id: "att-1",
              name: "chart.png",
              mimeType: "image/png",
              sizeBytes: 128,
            },
          ],
          streaming: false,
        },
      ],
      { hasMoreHistory: true },
    );

    const keptAssistantIds = keptRows
      .filter(
        (row): row is Extract<MessagesTimelineRow, { kind: "message" }> =>
          row.kind === "message" && row.message.role === "assistant",
      )
      .map((row) => row.message.id);
    expect(keptAssistantIds).toEqual([
      MessageId.make("cold-reply"),
      MessageId.make("user-reply"),
      MessageId.make("user-deferred-reply"),
      MessageId.make("failed-send-reply"),
      MessageId.make("attach-reply"),
    ]);

    // 4. Mid-run history gap (automated turn_start on older side, marker at newer seam) and a
    // run ending before a gap are both kept as unknown instead of hiding a possible user steer.
    const midGapRun = RunId.make("run-mid-gap");
    const tailGapRun = RunId.make("run-tail-gap");
    const gapRows = buildRows(
      [
        {
          ...itemBase(midGapRun, 1, 1),
          id: TurnItemId.make("mid-gap-start"),
          type: "user_message",
          createdBy: "system",
          creationSource: "server",
          messageId: MessageId.make("mid-gap-start"),
          inputIntent: "turn_start",
          text: "Scheduled wake",
          attachments: [],
        },
        {
          ...itemBase(midGapRun, 10, 10),
          id: TurnItemId.make("mid-gap-marker"),
          type: "assistant_message",
          messageId: MessageId.make("mid-gap-marker"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
        {
          ...itemBase(tailGapRun, 11, 11),
          id: TurnItemId.make("tail-gap-start"),
          type: "user_message",
          createdBy: "system",
          creationSource: "server",
          messageId: MessageId.make("tail-gap-start"),
          inputIntent: "turn_start",
          text: "Second wake",
          attachments: [],
        },
        {
          ...itemBase(tailGapRun, 12, 12),
          id: TurnItemId.make("tail-gap-marker"),
          type: "assistant_message",
          messageId: MessageId.make("tail-gap-marker"),
          text: NO_REPLY_MARKER,
          streaming: false,
        },
      ],
      {
        historyGaps: [
          { seamItemId: "mid-gap-marker", ordinal: 10 },
          { seamItemId: "after-tail-gap", ordinal: 20 },
        ],
      },
    );
    const gapAssistantIds = gapRows
      .filter(
        (row): row is Extract<MessagesTimelineRow, { kind: "message" }> =>
          row.kind === "message" && row.message.role === "assistant",
      )
      .map((row) => row.message.id);
    expect(gapAssistantIds).toEqual([
      MessageId.make("mid-gap-marker"),
      MessageId.make("tail-gap-marker"),
    ]);
  });

  it("hides completed blank assistant rows without attachments while keeping non-empty and attachment-only rows", () => {
    const rows = promachosTimelineRows([
      {
        kind: "message",
        id: "blank-whitespace",
        createdAt: at(1),
        message: {
          id: MessageId.make("blank-whitespace"),
          role: "assistant",
          text: "  \n ",
          createdAt: at(1),
          updatedAt: at(1),
          streaming: false,
          runId: null,
        },
        showAssistantMeta: true,
        showAssistantCopyButton: true,
        assistantCopyStreaming: false,
      },
      {
        kind: "message",
        id: "with-text",
        createdAt: at(2),
        message: {
          id: MessageId.make("with-text"),
          role: "assistant",
          text: "Delegated the worker.",
          createdAt: at(2),
          updatedAt: at(2),
          streaming: false,
          runId: null,
        },
        showAssistantMeta: true,
        showAssistantCopyButton: true,
        assistantCopyStreaming: false,
      },
      {
        kind: "message",
        id: "blank-with-attachment",
        createdAt: at(3),
        message: {
          id: MessageId.make("blank-with-attachment"),
          role: "assistant",
          text: "",
          createdAt: at(3),
          updatedAt: at(3),
          streaming: false,
          runId: null,
          attachments: [
            {
              type: "image",
              id: "att-1",
              name: "chart.png",
              mimeType: "image/png",
              sizeBytes: 128,
            },
          ],
        },
        showAssistantMeta: true,
        showAssistantCopyButton: true,
        assistantCopyStreaming: false,
      },
    ]).filter((row) => !row.id.startsWith(PROMACHOS_TIME_ROW_PREFIX));

    expect(rows.map((row) => row.id)).toEqual(["with-text", "blank-with-attachment"]);
  });
});
