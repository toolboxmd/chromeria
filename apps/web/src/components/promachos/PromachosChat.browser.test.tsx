import "~/index.css";

import { type LegendListRef } from "@legendapp/list/react";
import { EnvironmentId, MessageId, NodeId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { createRef, useState } from "react";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { SideThreadsOpenContext } from "../../hooks/useSideThreadTrigger";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { MessagesTimeline } from "../chat/MessagesTimeline";
import { PromachosInlineCard, PromachosInlineCardHost } from "./PromachosChat";
import { PromachosNoticeLine } from "./PromachosChrome";

function Chat({ inline }: { inline: boolean }) {
  const [host, setHost] = useState<HTMLDivElement | null>(null);
  return (
    <>
      <div className="chat-content-lane" data-testid="lane" />
      <PromachosInlineCardHost hostRef={setHost} />
      <div data-testid="composer">
        <PromachosInlineCard host={inline ? host : null}>How should this ship?</PromachosInlineCard>
      </div>
    </>
  );
}

async function wideViewport() {
  const viewport = { width: window.innerWidth, height: window.innerHeight };
  await page.viewport(1600, 900);
  return { [Symbol.asyncDispose]: () => page.viewport(viewport.width, viewport.height) };
}

it("shows the inline card as a whole card inside the chat column", async () => {
  await using _viewport = await wideViewport();
  await using screen = await render(<Chat inline />);
  const host = screen.container.querySelector<HTMLElement>("[data-promachos-inline-card-host]")!;
  await expect.element(page.elementLocator(host).getByText("How should this ship?")).toBeVisible();

  const lane = screen.getByTestId("lane").element().getBoundingClientRect();
  const hostBox = host.getBoundingClientRect();
  expect(lane.left).toBeGreaterThan(0);
  expect(hostBox.left).toBe(lane.left);
  expect(hostBox.width).toBe(lane.width);

  expect(host.querySelector("[data-composer-banner-surface]")).toHaveAttribute(
    "data-composer-banner-surface",
    "detached",
  );
  expect(screen.container.querySelector("[data-slot=composer-banner-attachment]")).toBeNull();
});

it("attaches the card to the composer once when the chat has no host", async () => {
  await using screen = await render(<Chat inline={false} />);
  const composer = screen.getByTestId("composer");
  await expect.element(composer.getByText("How should this ship?")).toBeVisible();

  const attachments = composer.element().querySelectorAll("[data-slot=composer-banner-attachment]");
  expect(attachments).toHaveLength(1);
  expect(attachments[0]!.querySelector("[data-composer-banner-surface]")).toHaveAttribute(
    "data-composer-banner-surface",
    "attached",
  );
});

it("reveals Reply and time beside his messages on hover without reserving vertical gap, and renders clickable column-fitted status lines", async () => {
  const threadId = ThreadId.make("thread-hover-meta");
  const childThreadId = ThreadId.make("thread-child-task");
  const runId = RunId.make("run-1");
  const at = DateTime.makeUnsafe("2026-03-17T19:12:28.000Z");
  const item = {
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
  const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        ...item,
        id: TurnItemId.make("question"),
        ordinal: 1,
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "web" as const,
        messageId: MessageId.make("question"),
        inputIntent: "turn_start" as const,
        text: "How did it go?",
        attachments: [],
      },
      {
        ...item,
        id: TurnItemId.make("sent"),
        ordinal: 2,
        type: "dynamic_tool" as const,
        toolName: "mcp__t3-code__send_to_user",
        input: { message: "Here is the draft." },
        output: { structuredContent: { sentMessage: "Here is the draft." }, content: [] },
      },
      {
        ...item,
        id: TurnItemId.make("answer"),
        ordinal: 3,
        type: "assistant_message" as const,
        messageId: MessageId.make("answer"),
        text: "All checks passed.",
        streaming: false,
      },
      {
        ...item,
        id: TurnItemId.make("notif-1"),
        ordinal: 4,
        type: "notification" as const,
        source: {
          kind: "delegated_task" as const,
          taskIds: [NodeId.make("task-1")],
          childThreadId,
        },
        outcome: "completed" as const,
        summary:
          'Delegated task "Fix Promachos vertical spacing and very long delegated task title that must truncate inside the chat column" completed',
      },
    ].map((turnItem, position) => ({
      item: turnItem,
      position,
      visibility: "local" as const,
      sourceThreadId: threadId,
      sourceItemId: turnItem.id,
    })),
    optimisticMessages: [],
  });
  const onReplyToResponse = vi.fn();
  const onOpenThread = vi.fn();
  const container = document.createElement("div");
  container.style.cssText = "height: 600px; width: 900px; display: flex; flex-direction: column;";
  await using screen = await render(
    <MessagesTimeline
      presentation="promachos"
      timelineEntries={timelineEntries}
      onReplyToResponse={onReplyToResponse}
      isWorking={false}
      listRef={createRef<LegendListRef | null>()}
      latestRun={{
        runId,
        status: "completed",
        startedAt: "2026-03-17T19:12:28.000Z",
        completedAt: "2026-03-17T19:12:28.000Z",
      }}
      turnDiffSummaries={[]}
      runs={[]}
      routeThreadKey={`environment-local:${threadId}`}
      onOpenThread={onOpenThread}
      onForkFromRun={async () => {}}
      supportsConversationRollback={false}
      onRevertToTurnCount={() => {}}
      isRevertingCheckpoint={false}
      onImageExpand={() => {}}
      activeThreadEnvironmentId={"environment-local" as never}
      markdownCwd={undefined}
      resolvedTheme="light"
      timestampFormat="24-hour"
      workspaceRoot={undefined}
      anchorMessageId={null}
      onAnchorReady={() => {}}
      onAnchorSizeChanged={() => {}}
      contentInsetEndAdjustment={0}
      emptyPlaceholderInset={0}
      liveFollowEnabled
      onIsAtEndChange={() => {}}
    />,
    { container },
  );

  // His reply and a message he sent with `send_to_user` are both bubbles with out-of-flow hover meta (0 px below).
  for (const [text, messageId] of [
    ["All checks passed.", "answer"],
    ["Here is the draft.", "sent"],
  ] as const) {
    const bubble = screen.getByText(text);
    await expect.element(bubble).toBeVisible();
    const row = bubble.element().closest<HTMLElement>("[data-timeline-row-id]")!;
    const meta = row.querySelector<HTMLElement>("[data-promachos-assistant-meta]")!;
    expect(getComputedStyle(meta).position).toBe("absolute");
    const bubbleBox = bubble.element().getBoundingClientRect();
    const metaBox = meta.getBoundingClientRect();
    // Meta floats in the right gutter beside the bubble, not stacked underneath it.
    expect(metaBox.left).toBeGreaterThanOrEqual(bubbleBox.right - 1);
    expect(metaBox.bottom).toBeLessThanOrEqual(bubbleBox.bottom + 12);

    await userEvent.hover(screen.getByText("How did it go?"));
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("0"));
    await userEvent.hover(bubble);
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("1"));

    expect(
      [...meta.querySelectorAll("button")].map((button) => button.getAttribute("aria-label")),
    ).toEqual(["Reply to this response"]);
    expect(meta.querySelector("p")?.textContent).toMatch(/\d{1,2}:\d{2}/);

    await page.elementLocator(meta).getByRole("button", { name: "Reply to this response" }).click();
    expect(onReplyToResponse).toHaveBeenLastCalledWith(
      expect.objectContaining({
        citation: expect.objectContaining({ threadId, messageId: MessageId.make(messageId) }),
      }),
    );
  }

  // Tight resting gap measured directly between visible bubble edges (not outer row wrappers).
  const userBubble = screen
    .getByText("How did it go?")
    .element()
    .closest<HTMLElement>("[data-user-message-bubble]")!;
  const sentBubble = screen.getByText("Here is the draft.").element().closest<HTMLElement>("div")!;
  const answerBubble = screen
    .getByText("All checks passed.")
    .element()
    .closest<HTMLElement>("div")!;
  expect(
    sentBubble.getBoundingClientRect().top - userBubble.getBoundingClientRect().bottom,
  ).toBeLessThanOrEqual(16);
  expect(
    answerBubble.getBoundingClientRect().top - sentBubble.getBoundingClientRect().bottom,
  ).toBeLessThanOrEqual(16);

  // Floated user timestamp sits outside the dark outbound bubble so it keeps normal canvas contrast in light mode.
  const floatedUserActions = userBubble
    .closest<HTMLElement>("[data-timeline-row-id]")!
    .querySelector<HTMLElement>('[data-user-message-actions="float"]')!;
  expect(userBubble.contains(floatedUserActions)).toBe(false);
  const userTimestamp = floatedUserActions.querySelector<HTMLElement>("p")!;
  const bubbleTextColor = getComputedStyle(screen.getByText("How did it go?").element()).color;
  expect(getComputedStyle(userTimestamp).color).not.toBe(bubbleTextColor);

  // Clean inline status line stays strictly inside the chat column and navigates on click.
  const noticeLine = screen.container.querySelector<HTMLElement>("[data-promachos-notice-line]")!;
  await expect.element(page.elementLocator(noticeLine)).toBeVisible();
  const noticeButton = page.elementLocator(noticeLine).getByRole("button");
  await expect.element(noticeButton).toBeVisible();
  expect(noticeButton.element().textContent).toContain("Fix Promachos vertical spacing");
  expect(noticeButton.element().textContent).not.toContain('Delegated task "');

  const laneBox = noticeLine.closest<HTMLElement>(".chat-content-lane")!.getBoundingClientRect();
  const noticeBox = noticeButton.element().getBoundingClientRect();
  expect(noticeBox.left).toBeGreaterThanOrEqual(laneBox.left - 1);
  expect(noticeBox.right).toBeLessThanOrEqual(laneBox.right + 1);

  await noticeButton.click();
  expect(onOpenThread).toHaveBeenCalledWith(childThreadId);
});

it("reserves 0 px for hidden user and assistant hover toolbars on narrow desktop panes (< 37rem)", async () => {
  const threadId = ThreadId.make("thread-narrow-promachos");
  const runId = RunId.make("run-narrow");
  const at = DateTime.makeUnsafe("2026-03-17T19:12:28.000Z");
  const item = {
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
  const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        ...item,
        id: TurnItemId.make("q-narrow"),
        ordinal: 1,
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "web" as const,
        messageId: MessageId.make("q-narrow"),
        inputIntent: "turn_start" as const,
        text: "Short question",
        attachments: [],
      },
      {
        ...item,
        id: TurnItemId.make("a-narrow"),
        ordinal: 2,
        type: "assistant_message" as const,
        messageId: MessageId.make("a-narrow"),
        text: "Short reply",
        streaming: false,
      },
    ].map((turnItem, position) => ({
      item: turnItem,
      position,
      visibility: "local" as const,
      sourceThreadId: threadId,
      sourceItemId: turnItem.id,
    })),
    optimisticMessages: [],
  });
  const container = document.createElement("div");
  // 480px < 37rem (592px) triggers narrow-pane layout.
  container.style.cssText = "height: 500px; width: 480px; display: flex; flex-direction: column;";
  await using screen = await render(
    <MessagesTimeline
      presentation="promachos"
      timelineEntries={timelineEntries}
      isWorking={false}
      listRef={createRef<LegendListRef | null>()}
      latestRun={{
        runId,
        status: "completed",
        startedAt: "2026-03-17T19:12:28.000Z",
        completedAt: "2026-03-17T19:12:28.000Z",
      }}
      turnDiffSummaries={[]}
      runs={[]}
      routeThreadKey={`environment-local:${threadId}`}
      onOpenThread={() => {}}
      onForkFromRun={async () => {}}
      supportsConversationRollback={false}
      onRevertToTurnCount={() => {}}
      isRevertingCheckpoint={false}
      onImageExpand={() => {}}
      activeThreadEnvironmentId={"environment-local" as never}
      markdownCwd={undefined}
      resolvedTheme="light"
      timestampFormat="24-hour"
      workspaceRoot={undefined}
      anchorMessageId={null}
      onAnchorReady={() => {}}
      onAnchorSizeChanged={() => {}}
      contentInsetEndAdjustment={0}
      emptyPlaceholderInset={0}
      liveFollowEnabled
      onIsAtEndChange={() => {}}
    />,
    { container },
  );

  const userBubble = screen
    .getByText("Short question")
    .element()
    .closest<HTMLElement>("[data-user-message-bubble]")!;
  const replyBubble = screen.getByText("Short reply").element().closest<HTMLElement>("div")!;
  await expect.element(page.elementLocator(replyBubble)).toBeVisible();

  // Visible bubble-to-bubble gap stays tight (<= 16px) even below 37rem on fine pointers.
  expect(
    replyBubble.getBoundingClientRect().top - userBubble.getBoundingClientRect().bottom,
  ).toBeLessThanOrEqual(16);
});

it("renders PromachosNoticeLine as plain text in read-only timelines and routes unconnected remote targets safely", async () => {
  const onOpenThread = vi.fn();
  const localNotice = {
    label: "Fix build · completed",
    tone: "completed" as const,
    target: { threadId: ThreadId.make("child-1") },
  };
  await using readOnlyScreen = await render(
    <SideThreadsOpenContext value={false}>
      <PromachosNoticeLine notice={localNotice} parentRef={null} onOpenThread={onOpenThread} />
    </SideThreadsOpenContext>,
  );
  await expect.element(readOnlyScreen.getByText("Fix build · completed")).toBeVisible();
  expect(readOnlyScreen.container.querySelector("button")).toBeNull();

  // Remote child on an unconnected environment cannot open directly without a parent linked route.
  const remoteNotice = {
    label: "Remote task · completed",
    tone: "completed" as const,
    target: {
      threadId: ThreadId.make("remote-child-1"),
      environmentId: EnvironmentId.make("env-remote-unconnected"),
    },
  };
  await using remoteScreen = await render(
    <PromachosNoticeLine
      notice={remoteNotice}
      parentRef={{
        environmentId: EnvironmentId.make("env-local"),
        threadId: ThreadId.make("parent-1"),
      }}
      onOpenThread={onOpenThread}
    />,
  );
  await expect.element(remoteScreen.getByText("Remote task · completed")).toBeVisible();
  expect(remoteScreen.container.querySelector("button")).toBeNull();
  expect(onOpenThread).not.toHaveBeenCalled();
});
