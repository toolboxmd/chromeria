import {
  EnvironmentId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { mSource } from "gt-react-native";
import { describe, expect, it } from "vite-plus/test";

import {
  buildThreadFeed,
  deriveThreadFeedPresentation,
  foldKeepWarmPings,
  runFoldAgentsLink,
  type ThreadFeedEntry,
  withThreadActiveAgents,
} from "@t3tools/client-runtime/work-log/thread-feed";
import { createThreadFeedGrouping } from "../threads/pending-thread-feed";
import {
  PROMACHOS_AGENTS_ROW_ID,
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

  describe("live agents", () => {
    const runId = RunId.make("run-agents");
    const threadId = ThreadId.make("thread-agents");
    const at = (second: number) => DateTime.makeUnsafe(`2026-11-23T14:00:0${second}.000Z`);
    const base = (id: string, ordinal: number, status: "completed" | "running") => ({
      id: TurnItemId.make(id),
      threadId,
      runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal,
      status,
      title: null,
      startedAt: at(ordinal),
      completedAt: status === "running" ? null : at(ordinal),
      updatedAt: at(ordinal),
    });
    const agent = (
      id: string,
      ordinal: number,
      status: "completed" | "running",
      fields: Partial<Extract<OrchestrationV2TurnItem, { type: "subagent" }>> = {},
    ): OrchestrationV2TurnItem => ({
      ...base(id, ordinal, status),
      type: "subagent",
      subagentId: NodeId.make(id),
      origin: "app_owned",
      driver: ProviderDriverKind.make("codex"),
      providerInstanceId: ProviderInstanceId.make("codex"),
      childThreadId: ThreadId.make(`child-${id}`),
      prompt: "Check the build",
      result: null,
      ...fields,
    });
    /** Each turn is a user message and its agents; `ping` ends the thread with a keep-warm ping. */
    const feedRows = (
      turns: ReadonlyArray<ReadonlyArray<OrchestrationV2TurnItem>>,
      options: {
        readonly working?: boolean;
        readonly ping?: boolean;
        readonly workflowAgents?: ReadonlyMap<string, { live: number; total: number }>;
        readonly expanded?: (feed: ReadonlyArray<ThreadFeedEntry>) => ReadonlySet<RunId>;
      },
    ) => {
      const prompt = (id: string, turnId: RunId) => ({
        ...base(id, 1, "completed"),
        runId: turnId,
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "mobile" as const,
        messageId: MessageId.make(id),
        inputIntent: "turn_start" as const,
        text: "Check everything",
        attachments: [],
      });
      const runIds = turns.map((_, index) => RunId.make(`run-${index}`));
      const pingRunId = RunId.make("run-ping");
      const items: OrchestrationV2TurnItem[] = turns.flatMap((agents, index) => [
        prompt(`user-${index}`, runIds[index]!),
        ...agents.map((item) => ({ ...item, runId: runIds[index]! })),
      ]);
      if (options.ping)
        items.push(prompt("keep-warm:thread:0:1", pingRunId), {
          ...base("ping-tool", 2, "completed"),
          runId: pingRunId,
          type: "dynamic_tool",
          toolName: "mcp__t3-code__t3_thread_list",
          input: {},
        });
      const feed = buildThreadFeed(
        items.map((item, position) => ({
          item,
          position,
          visibility: "local" as const,
          sourceThreadId: item.threadId,
          sourceItemId: item.id,
        })),
      );
      return foldKeepWarmPings(
        deriveThreadFeedPresentation(
          feed,
          {
            runId: options.ping ? pingRunId : runIds.at(-1)!,
            status: options.working ? "running" : "completed",
            startedAt: "2026-11-23T14:00:01.000Z",
            completedAt: options.working ? null : "2026-11-23T14:00:09.000Z",
          },
          options.expanded?.(feed) ?? new Set(),
          options.expanded ? promachosWorkGroupIds(feed) : new Set(),
          options.working ? "2026-11-23T14:00:01.000Z" : null,
          false,
          undefined,
          {
            hasSubagents: true,
            toolCallVisibility: "showAll",
            revealedMessageId: null,
            ...(options.workflowAgents === undefined
              ? {}
              : { workflowAgents: options.workflowAgents as never }),
          },
        ),
      );
    };
    const present = (
      agents: ReadonlyArray<OrchestrationV2TurnItem>,
      options: { readonly activeAgentCount: number } & Parameters<typeof feedRows>[1],
    ) =>
      promachosFeedRows(
        feedRows([agents], { ...options, expanded: promachosRunIds }),
        options.activeAgentCount,
      );
    const counted = (rows: ReadonlyArray<ThreadFeedEntry>) =>
      rows.flatMap((entry) =>
        entry.type === "thinking" && entry.promachosAgentsLabel !== undefined
          ? [[entry.id, entry.promachosAgentsLabel]]
          : [],
      );

    it("counts a running turn's agents on the status row", () => {
      const rows = present([agent("a", 2, "running"), agent("b", 3, "running")], {
        working: true,
        activeAgentCount: 2,
      });
      expect(counted(rows)).toEqual([[PROMACHOS_STATUS_ROW_ID, "2 active agents"]]);
      expect(rows.at(-1)?.id).toBe(PROMACHOS_STATUS_ROW_ID);
    });

    it("keeps the count once he is done while agents run, and shows nothing when none does", () => {
      const running = present([agent("a", 2, "running")], { working: false, activeAgentCount: 1 });
      expect(counted(running)).toEqual([[PROMACHOS_AGENTS_ROW_ID, "1 active agent"]]);
      expect(running.some((entry) => entry.id === PROMACHOS_STATUS_ROW_ID)).toBe(false);

      // A feed without a turn to count on gets a row of its own, as in an ordinary chat.
      expect(counted(present([], { working: false, activeAgentCount: 3 }))).toEqual([
        [PROMACHOS_AGENTS_ROW_ID, "3 active agents"],
      ]);

      const quiet = present([agent("a", 2, "completed")], { working: false, activeAgentCount: 0 });
      expect(quiet.some((entry) => entry.id === PROMACHOS_AGENTS_ROW_ID)).toBe(false);
      expect(counted(quiet)).toEqual([]);
      expect(counted(present([], { working: false, activeAgentCount: 0 }))).toEqual([]);
    });

    it("counts a workflow's agents beside a linked child that has no thread yet", () => {
      const linked = agent("linked", 3, "running", {
        childThreadId: null,
        remoteChild: { environmentId: EnvironmentId.make("env-peer"), label: "Peer" } as never,
      });
      expect(
        counted(
          present([agent("workflow", 2, "running"), linked], {
            working: true,
            workflowAgents: new Map([["workflow", { live: 3, total: 5 }]]),
            activeAgentCount: 4,
          }),
        ),
      ).toEqual([[PROMACHOS_STATUS_ROW_ID, "4 active agents"]]);
    });

    it.each([false, true])(
      "counts agents from separate turns in both kinds of chat (after a keep-warm ping: %s)",
      (ping) => {
        const turns = [[agent("a", 2, "running")], [agent("b", 2, "running")]];
        const promachos = feedRows(turns, { ping, expanded: promachosRunIds });
        expect(promachos.some((entry) => entry.type === "keep-warm")).toBe(ping);
        expect(counted(promachosFeedRows(promachos, 2))).toEqual([
          [PROMACHOS_AGENTS_ROW_ID, "2 active agents"],
        ]);
        expect(counted(promachosFeedRows(promachos, 0))).toEqual([]);

        const rows = feedRows(turns, { ping });
        const links = (count: number) =>
          withThreadActiveAgents(rows, count).flatMap((entry) => {
            const link = entry.type === "run-fold" ? runFoldAgentsLink(entry, mSource) : null;
            return link?.active ? [[entry.id, link.label]] : [];
          });
        const newest = rows.findLast((entry) => entry.type === "run-fold")!;
        expect(links(2).at(-1)).toEqual([newest.id, "2 active agents"]);
        expect(links(0).some(([id]) => id === newest.id)).toBe(false);

        // Unchanged rows, the counted one too, keep their identity and do not render again.
        const again = withThreadActiveAgents(rows, 2);
        for (const [index, entry] of withThreadActiveAgents(rows, 2).entries())
          expect(again[index]).toBe(entry);
      },
    );
  });

  it("holds his reply back while it is written, showing the typing status instead", () => {
    const reply = row({
      type: "message",
      id: "reply",
      message: { role: "assistant", streaming: true, text: "Here is" },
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

  it("hides quiet replies and streaming marker prefixes on phone, and keeps a reply marked noReply", () => {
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

    const runFeed = (items: ReadonlyArray<OrchestrationV2TurnItem>) => {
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
      return promachosFeedRows(presented);
    };

    // A quiet reply, stored blank or as an older server's exact marker, is hidden.
    for (const text of ["", "  [[no-reply]]\n"]) {
      expect(
        runFeed([
          {
            ...baseItem(RunId.make("run-wake"), 1, 1),
            id: TurnItemId.make("wake-1"),
            type: "assistant_message",
            messageId: MessageId.make("wake-1"),
            text,
            streaming: false,
          },
        ]),
      ).toEqual([]);
    }

    // A stream that started as the marker suppresses the typing row; a diverging one shows it.
    for (const prefix of ["[", "[[no-", "[[no-reply]]"]) {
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

    // A quiet reply the server marked noReply keeps its bubble for the "No reply" note.
    const owed = runFeed([
      {
        ...baseItem(RunId.make("run-user"), 1, 1),
        id: TurnItemId.make("a-owed"),
        type: "assistant_message",
        messageId: MessageId.make("a-owed"),
        text: "",
        noReply: true,
        streaming: false,
      },
    ]);
    expect(owed.flatMap((entry) => (entry.type === "message" ? [entry.message.id] : []))).toEqual([
      MessageId.make("a-owed"),
    ]);
  });
});
