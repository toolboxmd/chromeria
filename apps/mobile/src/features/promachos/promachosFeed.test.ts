import { MessageId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import {
  buildThreadFeed,
  deriveThreadFeedPresentation,
  type ThreadFeedEntry,
} from "@t3tools/client-runtime/work-log/thread-feed";
import { createThreadFeedGrouping } from "../threads/pending-thread-feed";
import {
  PROMACHOS_STATUS_ROW_ID,
  PROMACHOS_TYPING_ROW_ID,
  PROMACHOS_VOICE_RECEIPT_ROW_PREFIX,
  getPromachosVoiceCallReceipt,
  promachosFeedRows,
  promachosRunIds,
  promachosWorkGroupIds,
} from "./promachosFeed";

// Only the fields the presentation reads; the rest of each row is irrelevant here.
const row = (fields: Record<string, unknown>) =>
  ({
    createdAt: "2026-11-23T14:00:00.000Z",
    runId: "run-1",
    ...fields,
  }) as unknown as ThreadFeedEntry;
const activity = (type: string, summary = "") => ({
  id: `${type}-activity`,
  summary,
  projectedItem: { item: { type } },
});

describe("promachosFeedRows", () => {
  it("keeps the conversation and errors, and collapses his work into one status row", () => {
    const user = row({ type: "message", id: "user", message: { role: "user", streaming: false } });
    const reply = row({
      type: "message",
      id: "reply",
      message: { role: "assistant", text: "All set.", streaming: false },
    });
    const rows = promachosFeedRows([
      user,
      row({ type: "run-fold", id: "fold", workingSince: "2026-11-23T14:00:00.000Z" }),
      row({ type: "activity-group", id: "tools", activities: [activity("dynamic_tool")] }),
      row({ type: "work-toggle", id: "read", live: false, summary: "Read 2 files" }),
      row({ type: "keep-warm", id: "warm", label: "Cache kept warm" }),
      row({
        type: "activity-group",
        id: "mixed",
        activities: [activity("dynamic_tool"), activity("error")],
      }),
      reply,
      row({ type: "work-toggle", id: "search", live: true, summary: "Searching the web" }),
      row({ type: "thinking", id: "live" }),
    ]);
    expect(rows.map((entry) => entry.id)).toEqual([
      "promachos-time:user",
      "user",
      "mixed",
      "reply",
      PROMACHOS_STATUS_ROW_ID,
    ]);
    expect(rows[2]).toMatchObject({ activities: [activity("error")] });
    expect(rows.at(-1)).toMatchObject({ type: "thinking", label: "Searching the web" });
  });

  it("holds his reply back while it is written, showing the typing status instead", () => {
    const reply = row({
      type: "message",
      id: "reply",
      message: { role: "assistant", streaming: true },
    });
    expect(promachosFeedRows([row({ type: "thinking", id: "live" }), reply])).toEqual([
      expect.objectContaining({ id: PROMACHOS_TYPING_ROW_ID }),
    ]);
  });

  it("shows a Drafter notice inline, and starts a time line after a long pause or a new day", () => {
    // Local wall-clock times, so the day boundary holds in any timezone.
    const local = (day: number, hour: number, minute: number) =>
      new Date(2026, 10, day, hour, minute).toISOString();
    const message = (id: string, createdAt: string) =>
      row({ type: "message", id, createdAt, message: { role: "user", streaming: false } });
    expect(
      promachosFeedRows([
        message("late", local(23, 23, 50)),
        message("next-day", local(24, 0, 10)),
        message("soon-after", local(24, 0, 20)),
      ]).map((entry) => entry.id),
    ).toEqual(["promachos-time:late", "late", "promachos-time:next-day", "next-day", "soon-after"]);

    const rows = promachosFeedRows([
      row({ type: "message", id: "a", message: { role: "user", streaming: false } }),
      row({
        type: "activity-group",
        id: "drafter",
        activities: [
          {
            id: "subagent-activity",
            summary: "Started Drafter: fix the build",
            projectedItem: {
              item: {
                type: "subagent",
                status: "completed",
                title: "Drafter: fix the build",
                subagentId: "sub-1",
                childThreadId: "child-1",
              },
            },
          },
        ],
      }),
      row({
        type: "message",
        id: "b",
        createdAt: "2026-11-23T16:00:00.000Z",
        message: { role: "assistant", text: "Build fixed.", streaming: false },
      }),
    ]);
    expect(
      rows.map((entry) => [entry.id, entry.type === "thinking" ? (entry.label ?? null) : null]),
    ).toEqual([
      ["promachos-time:a", null],
      ["a", null],
      ["promachos-notice:subagent-activity", "Drafter: fix the build"],
      ["promachos-time:b", null],
      ["b", null],
    ]);
  });

  it("names a lone live tool call in the status line", () => {
    const rows = promachosFeedRows([
      row({
        type: "activity-group",
        id: "tool",
        activities: [{ ...activity("dynamic_tool", "Searching the web"), live: true }],
      }),
    ]);
    expect(rows.at(-1)).toMatchObject({ id: PROMACHOS_STATUS_ROW_ID, label: "Searching the web" });
  });

  it("keeps requests for the user and shows no status once he is done", () => {
    const request = row({
      type: "activity-group",
      id: "secret",
      activities: [activity("secret_request")],
    });
    expect(
      promachosFeedRows([request, row({ type: "work-toggle", id: "done", live: false })]),
    ).toEqual([expect.objectContaining({ id: "promachos-time:secret" }), request]);
  });

  it("keeps handoff_request, proposed_plan, run_interrupt_result, thread_created, mcpSignIn, and failed compaction", () => {
    const handoffRequest = row({
      type: "activity-group",
      id: "handoff-req",
      activities: [activity("handoff_request")],
    });
    const plan = row({
      type: "activity-group",
      id: "plan",
      activities: [activity("proposed_plan")],
    });
    const interrupt = row({
      type: "activity-group",
      id: "interrupt",
      activities: [activity("run_interrupt_result")],
    });
    const created = row({
      type: "activity-group",
      id: "created",
      activities: [activity("thread_created")],
    });
    const mcpSignIn = row({
      type: "activity-group",
      id: "mcp-signin",
      activities: [
        {
          id: "signin-activity",
          summary: "Sign in to Linear",
          projectedItem: {
            item: {
              type: "system_notice",
              providerThreadId: "pt-1",
              mcpSignIn: { server: "linear" },
            },
          },
        },
      ],
    });
    const failedCompaction = row({
      type: "activity-group",
      id: "compact-fail",
      activities: [
        {
          id: "compact-fail-activity",
          summary: "Compaction failed",
          projectedItem: { item: { type: "compaction", status: "failed" } },
        },
      ],
    });
    const completedCompaction = row({
      type: "activity-group",
      id: "compact-ok",
      activities: [
        {
          id: "compact-ok-activity",
          summary: "Context compacted",
          projectedItem: { item: { type: "compaction", status: "completed" } },
        },
      ],
    });

    const rows = promachosFeedRows([
      handoffRequest,
      plan,
      interrupt,
      created,
      mcpSignIn,
      failedCompaction,
      completedCompaction,
    ]).filter((entry) => !entry.id.startsWith("promachos-time:"));

    expect(rows).toEqual([handoffRequest, plan, interrupt, created, mcpSignIn, failedCompaction]);
  });

  it("preserves errors, notices, and live status from the same activity-group", () => {
    const rows = promachosFeedRows([
      row({
        type: "activity-group",
        id: "mixed-all",
        activities: [
          activity("error", "Provider failed"),
          {
            id: "subagent-activity",
            summary: "Started Drafter: fix tests",
            projectedItem: {
              item: {
                type: "subagent",
                status: "completed",
                title: "Drafter: fix tests",
                subagentId: "sub-2",
                childThreadId: null,
              },
            },
          },
          {
            id: "notification-activity",
            summary: 'Delegated task "Check PR" completed',
            projectedItem: {
              item: {
                type: "notification",
                source: { kind: "delegated_task", taskIds: ["task-1"], childThreadId: "child-pr" },
                outcome: "completed",
                summary: 'Delegated task "Check PR" completed',
              },
            },
          },
          activity("handoff", "Switched provider"),
          { ...activity("dynamic_tool", "Asking for a secret"), live: true },
        ],
      }),
    ]).filter((entry) => !entry.id.startsWith("promachos-time:"));

    expect(rows).toEqual([
      expect.objectContaining({
        type: "activity-group",
        id: "mixed-all",
        activities: [activity("error", "Provider failed")],
      }),
      expect.objectContaining({
        type: "thinking",
        id: "promachos-notice:subagent-activity",
        label: "Drafter: fix tests",
      }),
      expect.objectContaining({
        type: "thinking",
        id: "promachos-notice:notification-activity",
        label: "Check PR · completed",
        promachosNotice: expect.objectContaining({
          tone: "completed",
          target: expect.objectContaining({ threadId: "child-pr" }),
        }),
      }),
      expect.objectContaining({
        type: "thinking",
        id: "promachos-notice:handoff-activity",
        label: "Switched provider",
      }),
      expect.objectContaining({
        type: "thinking",
        id: PROMACHOS_STATUS_ROW_ID,
        label: "Asking for a secret",
      }),
    ]);
  });

  it("keeps run_interrupt_result visible through the real pipeline when grouped with tool work", () => {
    const runId = RunId.make("run-stop");
    const threadId = ThreadId.make("thread-stop");
    const t1 = DateTime.makeUnsafe("2026-11-23T14:00:01.000Z");
    const t2 = DateTime.makeUnsafe("2026-11-23T14:00:02.000Z");
    const t3 = DateTime.makeUnsafe("2026-11-23T14:00:03.000Z");
    const userItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("u-stop"),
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
      creationSource: "mobile",
      messageId: MessageId.make("msg-u-stop"),
      inputIntent: "turn_start",
      text: "Run a long check",
      attachments: [],
    };
    const toolItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("tool-stop"),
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
      toolName: "mcp__t3-code__t3_thread_list",
      input: {},
    };
    const interruptItem: OrchestrationV2TurnItem = {
      id: TurnItemId.make("interrupt-stop"),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 3,
      status: "completed",
      title: null,
      startedAt: t3,
      completedAt: t3,
      updatedAt: t3,
      type: "run_interrupt_result",
      message: "Stopped by user",
    };

    const feed = buildThreadFeed(
      [userItem, toolItem, interruptItem].map((item, position) => ({
        item,
        position,
        visibility: "local" as const,
        sourceThreadId: item.threadId,
        sourceItemId: item.id,
      })),
    );
    const presented = deriveThreadFeedPresentation(
      feed,
      {
        runId,
        status: "interrupted",
        startedAt: "2026-11-23T14:00:01.000Z",
        completedAt: "2026-11-23T14:00:03.000Z",
      },
      promachosRunIds(feed),
      promachosWorkGroupIds(feed),
    );
    const rows = promachosFeedRows(presented).filter(
      (entry) => !entry.id.startsWith("promachos-time:"),
    );

    expect(
      rows.some(
        (entry) =>
          entry.type === "activity-group" &&
          entry.activities.some((item) => item.projectedItem.item.id === interruptItem.id),
      ),
    ).toBe(true);
  });

  it("emits a clickable voice receipt row for system_notice items carrying voiceCallReceipt", () => {
    const receipt = {
      callId: "call-123",
      title: "Morning sync",
      durationSeconds: 135,
      startedAt: "2026-12-10T06:00:00.000Z",
      endedAt: "2026-12-10T06:02:15.000Z",
      entryCount: 4,
    };
    const rows = promachosFeedRows([
      row({
        type: "activity-group",
        id: "voice-group",
        activities: [
          {
            id: "voice-notice-1",
            summary: "Voice chat · 02:15",
            projectedItem: {
              item: {
                type: "system_notice",
                level: "info",
                message: "Voice chat · 02:15",
                voiceCallReceipt: receipt,
              },
            },
          },
        ],
      }),
    ]);

    const receiptRow = rows.find((entry) =>
      entry.id.startsWith(PROMACHOS_VOICE_RECEIPT_ROW_PREFIX),
    );
    expect(receiptRow).toBeDefined();
    expect(getPromachosVoiceCallReceipt(receiptRow!)).toEqual(receipt);

    // ThreadFeed shallow-clones every row through createThreadFeedGrouping(); the receipt must survive.
    const groupedRows = createThreadFeedGrouping()(rows, {});
    const groupedReceiptRow = groupedRows.find((entry) =>
      entry.id.startsWith(PROMACHOS_VOICE_RECEIPT_ROW_PREFIX),
    );
    expect(groupedReceiptRow).toBeDefined();
    expect(groupedReceiptRow).not.toBe(receiptRow);
    expect(groupedReceiptRow?.type).toBe("thinking");
    if (groupedReceiptRow?.type === "thinking") {
      expect(groupedReceiptRow.voiceCallReceipt).toEqual(receipt);
    }
    expect(getPromachosVoiceCallReceipt(groupedReceiptRow as ThreadFeedEntry)).toEqual(receipt);
  });

  it("hides wake marker and streaming prefixes on phone, and keeps user, failed send_to_user, attachment, and cold-page markers", () => {
    const threadId = ThreadId.make("thread-phone-no-reply");
    const t = (sec: number) =>
      DateTime.makeUnsafe(`2026-12-10T12:00:${String(sec).padStart(2, "0")}.000Z`);
    const baseItem = (runId: RunId, ordinal: number, sec: number) => ({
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

    const runFeed = (
      items: ReadonlyArray<OrchestrationV2TurnItem>,
      options?: {
        readonly hasMoreHistory?: boolean;
        readonly historyGaps?: ReadonlyArray<{
          readonly seamItemId: string;
          readonly ordinal: number;
        }>;
      },
    ) => {
      const feed = buildThreadFeed(
        items.map((item, position) => ({
          item,
          position,
          visibility: "local" as const,
          sourceThreadId: threadId,
          sourceItemId: item.id,
        })),
      );
      const presented = deriveThreadFeedPresentation(
        feed,
        null,
        promachosRunIds(feed),
        promachosWorkGroupIds(feed),
      );
      return promachosFeedRows(presented, {
        sourceFeed: feed,
        hasMoreHistory: options?.hasMoreHistory,
        historyGaps: options?.historyGaps,
      });
    };

    // Wake marker is hidden (no bubble, no time header).
    expect(
      runFeed([
        {
          ...baseItem(RunId.make("run-wake"), 1, 1),
          id: TurnItemId.make("wake-1"),
          type: "assistant_message",
          messageId: MessageId.make("wake-1"),
          text: "  [[no-reply]]\n",
          streaming: false,
        },
      ]),
    ).toEqual([]);

    // Streaming prefixes suppress typing row; diverging stream shows typing row.
    for (const prefix of ["", "[", "[[no-", "[[no-reply]]"]) {
      const streaming = runFeed([
        {
          ...baseItem(RunId.make("run-stream"), 1, 1),
          status: "running",
          id: TurnItemId.make("stream-1"),
          type: "assistant_message",
          messageId: MessageId.make("stream-1"),
          text: prefix,
          streaming: true,
        },
      ]);
      expect(streaming.map((entry) => entry.id)).not.toContain(PROMACHOS_TYPING_ROW_ID);
    }
    const diverged = runFeed([
      {
        ...baseItem(RunId.make("run-stream"), 1, 1),
        status: "running",
        id: TurnItemId.make("stream-2"),
        type: "assistant_message",
        messageId: MessageId.make("stream-2"),
        text: "[Status] All good",
        streaming: true,
      },
    ]);
    expect(diverged.map((entry) => entry.id)).toContain(PROMACHOS_TYPING_ROW_ID);

    // Cold-page split, user run, collapsed failed send_to_user, and attachments are kept.
    const coldRun = RunId.make("run-cold");
    const userRun = RunId.make("run-user");
    const failedSendRun = RunId.make("run-failed-send");
    const attachRun = RunId.make("run-attach");
    const kept = runFeed(
      [
        {
          ...baseItem(coldRun, 1, 1),
          id: TurnItemId.make("a-cold"),
          type: "assistant_message",
          messageId: MessageId.make("a-cold"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(userRun, 2, 2),
          id: TurnItemId.make("u-user"),
          type: "user_message",
          createdBy: "user",
          creationSource: "mobile",
          messageId: MessageId.make("u-user"),
          inputIntent: "turn_start",
          text: "Ping",
          attachments: [],
        },
        {
          ...baseItem(userRun, 3, 3),
          id: TurnItemId.make("a-user"),
          type: "assistant_message",
          messageId: MessageId.make("a-user"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(RunId.make("run-user-delegated"), 3, 3),
          id: TurnItemId.make("u-user-delegated"),
          type: "user_message",
          createdBy: "user",
          creationSource: "mobile",
          messageId: MessageId.make("u-user-delegated"),
          inputIntent: "turn_start",
          text: "Delegate check",
          attachments: [],
        },
        {
          ...baseItem(RunId.make("run-user-delegated"), 4, 4),
          id: TurnItemId.make("t-user-delegated"),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__delegate_task",
          input: { task: "Check" },
        },
        {
          ...baseItem(RunId.make("run-user-delegated"), 5, 5),
          id: TurnItemId.make("a-user-delegated"),
          type: "assistant_message",
          messageId: MessageId.make("a-user-delegated"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(RunId.make("run-user-deferred"), 6, 6),
          id: TurnItemId.make("u-user-deferred"),
          type: "user_message",
          createdBy: "user",
          creationSource: "mobile",
          messageId: MessageId.make("u-user-deferred"),
          inputIntent: "turn_start",
          text: "Do 200 steps",
          attachments: [],
        },
        {
          ...baseItem(RunId.make("run-user-deferred"), 7, 7),
          id: TurnItemId.make("c-user-deferred"),
          type: "command_execution",
          input: "pnpm test",
          deferredWork: {
            itemCount: 160,
            lastOrdinal: 170,
            cursor: "cursor-1",
          },
        },
        {
          ...baseItem(RunId.make("run-user-deferred"), 171, 8),
          id: TurnItemId.make("a-user-deferred"),
          type: "assistant_message",
          messageId: MessageId.make("a-user-deferred"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(failedSendRun, 4, 4),
          status: "failed",
          id: TurnItemId.make("t-failed-send"),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: { message: "Update" },
        },
        {
          ...baseItem(failedSendRun, 5, 5),
          id: TurnItemId.make("a-failed-send"),
          type: "assistant_message",
          messageId: MessageId.make("a-failed-send"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(attachRun, 6, 6),
          id: TurnItemId.make("a-attach"),
          type: "assistant_message",
          messageId: MessageId.make("a-attach"),
          text: "[[no-reply]]",
          attachments: [
            {
              type: "image",
              id: "att-1",
              name: "shot.png",
              mimeType: "image/png",
              sizeBytes: 64,
            },
          ],
          streaming: false,
        },
      ],
      { hasMoreHistory: true },
    );

    const keptIds = kept
      .filter(
        (entry): entry is Extract<ThreadFeedEntry, { readonly type: "message" }> =>
          entry.type === "message" && entry.message.role === "assistant",
      )
      .map((entry) => entry.message.id);
    expect(keptIds).toEqual([
      MessageId.make("a-cold"),
      MessageId.make("a-user"),
      MessageId.make("a-user-deferred"),
      MessageId.make("a-failed-send"),
      MessageId.make("a-attach"),
    ]);

    // Mid-run history gap (automated turn_start before gap, marker at newer seam) and a run
    // ending right before a gap stay visible (unknown) instead of hiding a possible steer.
    const midGapRun = RunId.make("run-mid-gap");
    const tailGapRun = RunId.make("run-tail-gap");
    const gapKept = runFeed(
      [
        {
          ...baseItem(midGapRun, 1, 1),
          id: TurnItemId.make("u-mid-gap-start"),
          type: "user_message",
          createdBy: "system",
          creationSource: "server",
          messageId: MessageId.make("u-mid-gap-start"),
          inputIntent: "turn_start",
          text: "Scheduled wake",
          attachments: [],
        },
        {
          ...baseItem(midGapRun, 10, 10),
          id: TurnItemId.make("a-mid-gap"),
          type: "assistant_message",
          messageId: MessageId.make("a-mid-gap"),
          text: "[[no-reply]]",
          streaming: false,
        },
        {
          ...baseItem(tailGapRun, 11, 11),
          id: TurnItemId.make("u-tail-gap-start"),
          type: "user_message",
          createdBy: "system",
          creationSource: "server",
          messageId: MessageId.make("u-tail-gap-start"),
          inputIntent: "turn_start",
          text: "Second wake",
          attachments: [],
        },
        {
          ...baseItem(tailGapRun, 12, 12),
          id: TurnItemId.make("a-tail-gap"),
          type: "assistant_message",
          messageId: MessageId.make("a-tail-gap"),
          text: "[[no-reply]]",
          streaming: false,
        },
      ],
      {
        historyGaps: [
          { seamItemId: "a-mid-gap", ordinal: 10 },
          { seamItemId: "after-tail-gap", ordinal: 20 },
        ],
      },
    );
    const gapKeptIds = gapKept
      .filter(
        (entry): entry is Extract<ThreadFeedEntry, { readonly type: "message" }> =>
          entry.type === "message" && entry.message.role === "assistant",
      )
      .map((entry) => entry.message.id);
    expect(gapKeptIds).toEqual([MessageId.make("a-mid-gap"), MessageId.make("a-tail-gap")]);
  });
});
