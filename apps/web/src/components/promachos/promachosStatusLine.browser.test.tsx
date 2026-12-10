import "~/index.css";

import { type LegendListRef } from "@legendapp/list/react";
import { MessageId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { createRef } from "react";
import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { MessagesTimeline } from "../chat/MessagesTimeline";

function syntheticTimeline(threadId: ThreadId, runId: RunId) {
  const at = DateTime.makeUnsafe("2026-12-10T10:00:00.000Z");
  const base = {
    threadId,
    runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    status: "completed" as const,
    title: null,
    startedAt: at,
    completedAt: at,
    updatedAt: at,
  };
  return deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        ...base,
        id: TurnItemId.make("user-1"),
        ordinal: 1,
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "web" as const,
        messageId: MessageId.make("user-1"),
        inputIntent: "turn_start" as const,
        text: "Ship the release and add the daily report schedule.",
        attachments: [],
      },
      {
        ...base,
        id: TurnItemId.make("tool-hidden"),
        ordinal: 2,
        type: "command_execution" as const,
        input: "vp run check:changed",
      },
      {
        ...base,
        id: TurnItemId.make("status-done"),
        ordinal: 3,
        type: "dynamic_tool" as const,
        toolName: "mcp__t3-code__send_to_user",
        input: { message: "Fade fix is live in TestFlight 43", status: { kind: "done" } },
        output: {
          structuredContent: {
            statusLine: { kind: "done", text: "Fade fix is live in TestFlight 43" },
          },
          content: [],
        },
      },
      {
        ...base,
        id: TurnItemId.make("status-changed"),
        ordinal: 4,
        type: "dynamic_tool" as const,
        toolName: "mcp__t3-code__send_to_user",
        input: {
          message: "New scheduled task: Amazon report, daily 08:00",
          status: { kind: "changed" },
        },
        output: {
          structuredContent: {
            statusLine: {
              kind: "changed",
              text: "New scheduled task: Amazon report, daily 08:00",
            },
          },
          content: [],
        },
      },
      {
        ...base,
        id: TurnItemId.make("reply-1"),
        ordinal: 5,
        type: "assistant_message" as const,
        messageId: MessageId.make("reply-1"),
        text: "Both are in place.",
        streaming: false,
      },
    ].map((item, position) => ({
      item,
      position,
      visibility: "local" as const,
      sourceThreadId: threadId,
      sourceItemId: item.id,
    })),
    optimisticMessages: [],
  });
}

it("renders send_to_user status lines as quiet notice lines in Promachos mode and as normal tool rows in Code view", async () => {
  const threadId = ThreadId.make("thread-status-lines");
  const runId = RunId.make("run-status-lines");
  const timelineEntries = syntheticTimeline(threadId, runId);
  const sharedProps = {
    timelineEntries,
    onReplyToResponse: vi.fn(),
    isWorking: false,
    listRef: createRef<LegendListRef | null>(),
    latestRun: {
      runId,
      status: "completed" as const,
      startedAt: "2026-12-10T10:00:00.000Z",
      completedAt: "2026-12-10T10:00:00.000Z",
    },
    turnDiffSummaries: [],
    runs: [],
    routeThreadKey: `environment-local:${threadId}`,
    onOpenThread: vi.fn(),
    onForkFromRun: async () => {},
    supportsConversationRollback: false,
    onRevertToTurnCount: () => {},
    isRevertingCheckpoint: false,
    onImageExpand: () => {},
    activeThreadEnvironmentId: "environment-local" as never,
    markdownCwd: undefined,
    resolvedTheme: "light" as const,
    timestampFormat: "24-hour" as const,
    workspaceRoot: undefined,
    anchorMessageId: null,
    onAnchorReady: () => {},
    onAnchorSizeChanged: () => {},
    contentInsetEndAdjustment: 0,
    emptyPlaceholderInset: 0,
    liveFollowEnabled: true,
    onIsAtEndChange: () => {},
  };

  const promachosContainer = document.createElement("div");
  promachosContainer.style.cssText =
    "height: 600px; width: 900px; display: flex; flex-direction: column;";
  await using promachosScreen = await render(
    <MessagesTimeline presentation="promachos" {...sharedProps} />,
    { container: promachosContainer },
  );

  await expect
    .element(promachosScreen.getByText("Fade fix is live in TestFlight 43"))
    .toBeVisible();
  await expect
    .element(promachosScreen.getByText("New scheduled task: Amazon report, daily 08:00"))
    .toBeVisible();

  const noticeLines = [
    ...promachosContainer.querySelectorAll<HTMLElement>("[data-promachos-notice-line]"),
  ];
  expect(
    noticeLines.map((node) => ({
      tone: node.getAttribute("data-promachos-notice-tone"),
      text: node.textContent?.trim(),
    })),
  ).toEqual([
    { tone: "completed", text: "Fade fix is live in TestFlight 43" },
    { tone: "neutral", text: "New scheduled task: Amazon report, daily 08:00" },
  ]);
  expect(promachosContainer.querySelectorAll("[data-promachos-assistant-meta]")).toHaveLength(1);

  const codeContainer = document.createElement("div");
  codeContainer.style.cssText =
    "height: 600px; width: 900px; display: flex; flex-direction: column;";
  await using codeScreen = await render(<MessagesTimeline {...sharedProps} />, {
    container: codeContainer,
  });

  await expect.element(codeScreen.getByText("Both are in place.")).toBeVisible();
  await userEvent.click(codeScreen.getByText(/Worked for/));
  const workGroup = codeScreen.getByText(/Ran 1 command and sent 2 messages/);
  await expect.element(workGroup).toBeVisible();
  await userEvent.click(workGroup);
  await expect.element(codeScreen.getByText(/vp run check:changed/)).toBeVisible();
  expect(codeContainer.querySelectorAll("[data-promachos-notice-line]")).toHaveLength(0);
  expect(codeContainer.textContent).not.toContain("Fade fix is live in TestFlight 43");
});
