import "~/index.css";

import { type LegendListRef } from "@legendapp/list/react";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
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

it("reveals Copy, Reply and time beside his messages on hover without reserving vertical gap, and renders clickable column-fitted status lines", async () => {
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
    // Meta floats in the right gutter beside the bubble without overlapping text or reserving vertical height.
    expect(metaBox.left).toBeGreaterThanOrEqual(bubbleBox.right - 1);

    await userEvent.hover(screen.getByText("How did it go?"));
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("0"));
    await userEvent.hover(bubble);
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("1"));

    expect(
      [...meta.querySelectorAll("button")].map((button) => button.getAttribute("aria-label")),
    ).toEqual(["Copy message", "Reply to this response"]);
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

  // Hovering the user bubble reveals Copy message and Copy prompt link above the following row.
  await userEvent.hover(userBubble);
  const inlineUserActions = userBubble
    .closest<HTMLElement>("[data-timeline-row-id]")!
    .querySelector<HTMLElement>('[data-user-message-actions="inline"]')!;
  await vi.waitFor(() => expect(getComputedStyle(inlineUserActions).opacity).toBe("1"));

  for (const label of ["Copy message", "Copy prompt link"]) {
    const button = page
      .elementLocator(inlineUserActions)
      .getByRole("button", { name: label })
      .element();
    const rect = button.getBoundingClientRect();
    const hit = document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
    expect(hit, `elementFromPoint for ${label}`).not.toBeNull();
    expect(button.contains(hit), `${label} should not be intercepted by the next row`).toBe(true);
  }
});

it.each([375, 480, 640, 900])(
  "keeps revealed PromachosAssistantMeta clear of both current and next bubble glyphs and clickable at %dpx",
  async (width) => {
    await using _viewport = await wideViewport();
    const threadId = ThreadId.make(`thread-overlap-${width}`);
    const runId = RunId.make(`run-overlap-${width}`);
    // Older date with 12-hour format ("11:45 PM") verifies compact time-of-day in the right gutter.
    const at = DateTime.makeUnsafe("2026-03-17T23:45:00.000Z");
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
    const wideText =
      "This is a wide multi-line Promachos assistant bubble whose final line stretches across the bubble width to verify the hover Reply button and time never cover any text glyphs.";
    const nextText =
      "Follow-up bubble directly underneath whose first line must also stay completely uncovered when hovering the bubble above.";
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [
        {
          ...item,
          id: TurnItemId.make(`a1-${width}`),
          ordinal: 1,
          type: "assistant_message" as const,
          messageId: MessageId.make(`a1-${width}`),
          text: wideText,
          streaming: false,
        },
        {
          ...item,
          id: TurnItemId.make(`a2-${width}`),
          ordinal: 2,
          type: "assistant_message" as const,
          messageId: MessageId.make(`a2-${width}`),
          text: nextText,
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
    container.style.cssText = `height: 500px; width: ${width}px; display: flex; flex-direction: column;`;
    await using screen = await render(
      <MessagesTimeline
        presentation="promachos"
        timelineEntries={timelineEntries}
        onReplyToResponse={() => true}
        isWorking={false}
        listRef={createRef<LegendListRef | null>()}
        latestRun={{
          runId,
          status: "completed",
          startedAt: "2026-03-17T23:45:00.000Z",
          completedAt: "2026-03-17T23:45:00.000Z",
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
        timestampFormat="12-hour"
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

    const firstParagraph = screen.getByText(wideText).element();
    const secondParagraph = screen.getByText(nextText).element();
    const firstBubble = firstParagraph.closest<HTMLElement>("div")!;
    const secondBubble = secondParagraph.closest<HTMLElement>("div")!;
    await expect.element(page.elementLocator(firstBubble)).toBeVisible();
    await expect.element(page.elementLocator(secondBubble)).toBeVisible();

    const beforeRect = firstBubble.getBoundingClientRect();
    // Resting bubble-to-bubble gap stays tight.
    expect(secondBubble.getBoundingClientRect().top - beforeRect.bottom).toBeLessThanOrEqual(16);

    const row = firstBubble.closest<HTMLElement>("[data-timeline-row-id]")!;
    const meta = row.querySelector<HTMLElement>("[data-promachos-assistant-meta]")!;
    await userEvent.hover(firstBubble);
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("1"));

    // Zero layout shift on hover.
    const afterRect = firstBubble.getBoundingClientRect();
    expect(afterRect.width).toBe(beforeRect.width);
    expect(afterRect.height).toBe(beforeRect.height);

    // Assert zero rectangle intersection with every glyph rect in BOTH the current and next bubble.
    const metaRect = meta.getBoundingClientRect();
    for (const [label, paragraph] of [
      ["current bubble", firstParagraph],
      ["next bubble", secondParagraph],
    ] as const) {
      const range = document.createRange();
      range.selectNodeContents(paragraph);
      for (const glyphRect of range.getClientRects()) {
        const overlaps =
          metaRect.left < glyphRect.right &&
          metaRect.right > glyphRect.left &&
          metaRect.top < glyphRect.bottom &&
          metaRect.bottom > glyphRect.top;
        expect(overlaps, `meta overlaps ${label} glyph rect at ${width}px`).toBe(false);
      }
    }

    // Assert elementFromPoint hits the Reply button cleanly.
    const replyButton = page
      .elementLocator(meta)
      .getByRole("button", { name: "Reply to this response" })
      .element();
    const replyRect = replyButton.getBoundingClientRect();
    const hit = document.elementFromPoint(
      replyRect.left + replyRect.width / 2,
      replyRect.top + replyRect.height / 2,
    );
    expect(hit, `elementFromPoint for Reply at ${width}px`).not.toBeNull();
    expect(replyButton.contains(hit), `Reply button intercepted at ${width}px`).toBe(true);
  },
);

it.each([375, 480, 640, 900])(
  "keeps Markdown footnote sections clear of PromachosAssistantMeta and footnote backlink clickable at %dpx",
  async (width) => {
    await using _viewport = await wideViewport();
    const threadId = ThreadId.make(`thread-footnote-${width}`);
    const runId = RunId.make(`run-footnote-${width}`);
    const at = DateTime.makeUnsafe("2026-03-17T23:45:00.000Z");
    const footnoteBody =
      "Footnote explanation that stretches across the footnote section to verify the right gutter keeps Reply and time clear of both footnote text and the backlink.";
    const markdown = `Claim with a citation.[^1]\n\n[^1]: ${footnoteBody}`;
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [
        {
          id: TurnItemId.make(`fn-${width}`),
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed" as const,
          title: null,
          startedAt: at,
          completedAt: at,
          updatedAt: at,
          type: "assistant_message" as const,
          messageId: MessageId.make(`fn-${width}`),
          text: markdown,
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
    container.style.cssText = `height: 500px; width: ${width}px; display: flex; flex-direction: column;`;
    await using screen = await render(
      <MessagesTimeline
        presentation="promachos"
        timelineEntries={timelineEntries}
        onReplyToResponse={() => true}
        isWorking={false}
        listRef={createRef<LegendListRef | null>()}
        latestRun={{
          runId,
          status: "completed",
          startedAt: "2026-03-17T23:45:00.000Z",
          completedAt: "2026-03-17T23:45:00.000Z",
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
        timestampFormat="12-hour"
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

    const section = screen.container.querySelector<HTMLElement>("section.footnotes")!;
    await expect.element(page.elementLocator(section)).toBeVisible();
    const row = section.closest<HTMLElement>("[data-timeline-row-id]")!;
    const meta = row.querySelector<HTMLElement>("[data-promachos-assistant-meta]")!;
    await userEvent.hover(section);
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("1"));

    // (a) Zero glyph-rect intersection between meta and footnote text.
    const metaRect = meta.getBoundingClientRect();
    const footnoteParagraph = section.querySelector<HTMLElement>("p")!;
    const range = document.createRange();
    range.selectNodeContents(footnoteParagraph);
    for (const glyphRect of range.getClientRects()) {
      const overlaps =
        metaRect.left < glyphRect.right &&
        metaRect.right > glyphRect.left &&
        metaRect.top < glyphRect.bottom &&
        metaRect.bottom > glyphRect.top;
      expect(overlaps, `meta overlaps footnote glyph rect at ${width}px`).toBe(false);
    }

    // (b) elementFromPoint at the footnote ↩ backlink hits the backlink (not Reply).
    const backlink = section.querySelector<HTMLAnchorElement>("a[data-footnote-backref]")!;
    const backlinkRect = backlink.getBoundingClientRect();
    const backlinkHit = document.elementFromPoint(
      backlinkRect.left + backlinkRect.width / 2,
      backlinkRect.top + backlinkRect.height / 2,
    );
    expect(backlinkHit, `elementFromPoint for backlink at ${width}px`).not.toBeNull();
    expect(backlink.contains(backlinkHit), `footnote backlink intercepted at ${width}px`).toBe(
      true,
    );

    // (c) elementFromPoint at Reply hits Reply.
    const replyButton = page
      .elementLocator(meta)
      .getByRole("button", { name: "Reply to this response" })
      .element();
    const replyRect = replyButton.getBoundingClientRect();
    const replyHit = document.elementFromPoint(
      replyRect.left + replyRect.width / 2,
      replyRect.top + replyRect.height / 2,
    );
    expect(replyHit, `elementFromPoint for Reply at ${width}px`).not.toBeNull();
    expect(replyButton.contains(replyHit), `Reply button intercepted at ${width}px`).toBe(true);
  },
);

it.each([375, 900])(
  "keeps a trailing full-width Promachos table card clear of PromachosAssistantMeta and both controls clickable at %dpx",
  async (width) => {
    await using _viewport = await wideViewport();
    const threadId = ThreadId.make(`thread-table-card-${width}`);
    const runId = RunId.make(`run-table-card-${width}`);
    const at = DateTime.makeUnsafe("2026-03-17T23:45:00.000Z");
    const markdown = [
      "Summary:",
      "",
      "| Sprawa | Kto prowadzi | Stan |",
      "| --- | --- | --- |",
      "| Księgowość | Wątek operacyjny za listopad | Czeka na potwierdzenie dokumentów i wysyłkę odpowiedzi do klienta. |",
    ].join("\n");
    const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
      visibleTurnItems: [
        {
          id: TurnItemId.make(`tbl-${width}`),
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed" as const,
          title: null,
          startedAt: at,
          completedAt: at,
          updatedAt: at,
          type: "assistant_message" as const,
          messageId: MessageId.make(`tbl-${width}`),
          text: markdown,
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
    container.style.cssText = `height: 500px; width: ${width}px; display: flex; flex-direction: column;`;
    await using screen = await render(
      <MessagesTimeline
        presentation="promachos"
        timelineEntries={timelineEntries}
        onReplyToResponse={() => true}
        isWorking={false}
        listRef={createRef<LegendListRef | null>()}
        latestRun={{
          runId,
          status: "completed",
          startedAt: "2026-03-17T23:45:00.000Z",
          completedAt: "2026-03-17T23:45:00.000Z",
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
        timestampFormat="12-hour"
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

    const card = screen.container.querySelector<HTMLElement>("[data-promachos-card]")!;
    await expect.element(page.elementLocator(card)).toBeVisible();
    const row = card.closest<HTMLElement>("[data-timeline-row-id]")!;
    const meta = row.querySelector<HTMLElement>("[data-promachos-assistant-meta]")!;
    await userEvent.hover(card);
    await vi.waitFor(() => expect(getComputedStyle(meta).opacity).toBe("1"));

    const metaRect = meta.getBoundingClientRect();
    for (const cell of card.querySelectorAll<HTMLElement>("td")) {
      const cellRect = cell.getBoundingClientRect();
      const overlaps =
        metaRect.left < cellRect.right &&
        metaRect.right > cellRect.left &&
        metaRect.top < cellRect.bottom &&
        metaRect.bottom > cellRect.top;
      expect(overlaps, `meta overlaps table cell at ${width}px`).toBe(false);
    }

    const copyButton = page
      .elementLocator(card)
      .getByRole("button", { name: "Copy table" })
      .element();
    const copyRect = copyButton.getBoundingClientRect();
    const copyHit = document.elementFromPoint(
      copyRect.left + copyRect.width / 2,
      copyRect.top + copyRect.height / 2,
    );
    expect(copyHit, `elementFromPoint for Copy table at ${width}px`).not.toBeNull();
    expect(copyButton.contains(copyHit), `Copy table button intercepted at ${width}px`).toBe(true);

    const replyButton = page
      .elementLocator(meta)
      .getByRole("button", { name: "Reply to this response" })
      .element();
    const replyRect = replyButton.getBoundingClientRect();
    const replyHit = document.elementFromPoint(
      replyRect.left + replyRect.width / 2,
      replyRect.top + replyRect.height / 2,
    );
    expect(replyHit, `elementFromPoint for Reply at ${width}px`).not.toBeNull();
    expect(replyButton.contains(replyHit), `Reply button intercepted at ${width}px`).toBe(true);
  },
);

it("isolates Promachos row z-index so sibling overlays at z-20 win over hovered toolbars when topFadeEnabled is false", async () => {
  const threadId = ThreadId.make("thread-isolation");
  const runId = RunId.make("run-isolation");
  const at = DateTime.makeUnsafe("2026-03-17T19:12:28.000Z");
  const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        id: TurnItemId.make("a-iso"),
        threadId,
        runId,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed" as const,
        title: null,
        startedAt: at,
        completedAt: at,
        updatedAt: at,
        type: "assistant_message" as const,
        messageId: MessageId.make("a-iso"),
        text: "Isolated timeline bubble",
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
  container.style.cssText =
    "position: relative; height: 400px; width: 640px; display: flex; flex-direction: column;";
  await using screen = await render(
    <>
      <MessagesTimeline
        presentation="promachos"
        topFadeEnabled={false}
        timelineEntries={timelineEntries}
        onReplyToResponse={() => true}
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
      />
      <button
        type="button"
        data-testid="sibling-overlay"
        style={{ position: "absolute", inset: 0, zIndex: 20 }}
      >
        Overlay action
      </button>
    </>,
    { container },
  );

  const bubble = screen.getByText("Isolated timeline bubble").element();
  const row = bubble.closest<HTMLElement>("[data-timeline-row-id]")!;
  const replyButton = row.querySelector<HTMLElement>(
    'button[aria-label="Reply to this response"]',
  )!;
  // Focus the Reply button inside the timeline so the LegendList row elevates to z-index: 100000.
  replyButton.focus();
  const overlay = screen.getByTestId("sibling-overlay").element();
  const replyRect = replyButton.getBoundingClientRect();
  const hit = document.elementFromPoint(
    replyRect.left + replyRect.width / 2,
    replyRect.top + replyRect.height / 2,
  );
  expect(hit).toBe(overlay);
});

it("renders PromachosNoticeLine as plain text in read-only timelines and routes inherited remoteChild via linked-read without RemoteTaskViewer", async () => {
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

  // Genuinely unresolved remote target (no remoteChild descriptor, unconnected env) stays plain text.
  const unresolvedRemoteNotice = {
    label: "Unresolved remote · completed",
    tone: "completed" as const,
    target: {
      threadId: ThreadId.make("remote-child-1"),
      environmentId: EnvironmentId.make("env-remote-unconnected"),
    },
  };
  await using unresolvedScreen = await render(
    <PromachosNoticeLine
      notice={unresolvedRemoteNotice}
      parentRef={{
        environmentId: EnvironmentId.make("env-local"),
        threadId: ThreadId.make("parent-1"),
      }}
      onOpenThread={onOpenThread}
    />,
  );
  await expect.element(unresolvedScreen.getByText("Unresolved remote · completed")).toBeVisible();
  expect(unresolvedScreen.container.querySelector("button")).toBeNull();

  // Inherited subagent with acknowledged remoteChild (lifecycleVersion: 1) and no fork-local subagent
  // record routes via linked-read instead of opening RemoteTaskViewer with the fork's parentThreadId.
  const inheritedRemoteNotice = {
    label: "Inherited remote · completed",
    tone: "completed" as const,
    target: {
      threadId: ThreadId.make("remote-child-2"),
      environmentId: EnvironmentId.make("env-remote-unconnected"),
      subagentId: NodeId.make("sub-inherited"),
      remoteChild: {
        environmentId: EnvironmentId.make("env-remote-unconnected"),
        threadId: ThreadId.make("remote-child-2"),
        label: "bestia",
        availability: "current" as const,
        launch: { lifecycleVersion: 1 } as never,
      },
    },
  };
  await using inheritedScreen = await render(
    <PromachosNoticeLine
      notice={inheritedRemoteNotice}
      parentRef={{
        environmentId: EnvironmentId.make("env-local"),
        threadId: ThreadId.make("forked-parent"),
      }}
      onOpenThread={onOpenThread}
    />,
  );
  const inheritedButton = inheritedScreen.container.querySelector("button");
  expect(inheritedButton).not.toBeNull();
  await page.elementLocator(inheritedButton!).click();
  expect(onOpenThread).not.toHaveBeenCalled();
  // Does not mount RemoteTaskViewer dialog querying the fork's parentThreadId.
  expect(document.querySelector('[role="dialog"]')).toBeNull();
});

it("hides wake no-reply markers in Promachos mode, shows muted No reply notes in Code mode and guarded runs, and strips boundary markers", async () => {
  const threadId = ThreadId.make("thread-no-reply-render");
  const at = DateTime.makeUnsafe("2026-12-10T12:00:00.000Z");
  const run1 = RunId.make("run-1-stripped");
  const run2 = RunId.make("run-2-wake-hidden");
  const run3 = RunId.make("run-3-user-marker");
  const run4 = RunId.make("run-4-failed-send");
  const baseItem = (runId: RunId, ordinal: number) => ({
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
    startedAt: at,
    completedAt: at,
    updatedAt: at,
  });

  const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        ...baseItem(run1, 1),
        id: TurnItemId.make("u1"),
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "web" as const,
        messageId: MessageId.make("u1"),
        inputIntent: "turn_start" as const,
        text: "Check the nightly deploy",
        attachments: [],
      },
      {
        ...baseItem(run1, 2),
        id: TurnItemId.make("a1"),
        type: "assistant_message" as const,
        messageId: MessageId.make("a1"),
        text: "[[no-reply]]\nNightly deploy succeeded.\n[[no-reply]]",
        streaming: false,
      },
      {
        ...baseItem(run2, 3),
        id: TurnItemId.make("a2-wake"),
        type: "assistant_message" as const,
        messageId: MessageId.make("a2-wake"),
        text: "  [[no-reply]]  ",
        streaming: false,
      },
      {
        ...baseItem(run3, 4),
        id: TurnItemId.make("u3"),
        type: "user_message" as const,
        createdBy: "user" as const,
        creationSource: "web" as const,
        messageId: MessageId.make("u3"),
        inputIntent: "turn_start" as const,
        text: "Anything else?",
        attachments: [],
      },
      {
        ...baseItem(run3, 5),
        id: TurnItemId.make("a3-user"),
        type: "assistant_message" as const,
        messageId: MessageId.make("a3-user"),
        text: "[[no-reply]]",
        streaming: false,
      },
      {
        ...baseItem(run4, 6),
        status: "failed" as const,
        id: TurnItemId.make("t4-failed-send"),
        type: "dynamic_tool" as const,
        toolName: "mcp__t3-code__send_to_user",
        input: { message: "Alert" },
      },
      {
        ...baseItem(run4, 7),
        id: TurnItemId.make("a4-failed-send"),
        type: "assistant_message" as const,
        messageId: MessageId.make("a4-failed-send"),
        text: "[[no-reply]]",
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

  const commonProps = {
    timelineEntries,
    isWorking: false,
    latestRun: {
      runId: run4,
      status: "completed" as const,
      startedAt: "2026-12-10T12:00:00.000Z",
      completedAt: "2026-12-10T12:00:00.000Z",
    },
    turnDiffSummaries: [],
    runs: [],
    routeThreadKey: `environment-local:${threadId}`,
    onOpenThread: () => {},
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

  // Promachos mode: wake marker (a2-wake) is hidden; user marker (a3-user) and failed send_to_user (a4-failed-send) show muted "No reply"; stripped reply shows only clean text.
  const promachosContainer = document.createElement("div");
  promachosContainer.style.cssText =
    "height: 700px; width: 900px; display: flex; flex-direction: column;";
  await using promachosScreen = await render(
    <MessagesTimeline
      {...commonProps}
      presentation="promachos"
      listRef={createRef<LegendListRef | null>()}
    />,
    { container: promachosContainer },
  );
  await expect.element(promachosScreen.getByText("Nightly deploy succeeded.")).toBeVisible();
  expect(promachosScreen.container.textContent).not.toContain("[[no-reply]]");
  expect(promachosScreen.container.querySelector('[data-message-id="a2-wake"]')).toBeNull();
  expect(promachosScreen.container.querySelectorAll('[data-no-reply-note="true"]')).toHaveLength(2);

  // Code mode: all three exact-marker rows render as muted "No reply" notes, a streaming prefix
  // renders nothing (no raw "[[no-re" flicker), and boundary markers stay unmodified in Code view.
  const streamingPrefixEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: [
      {
        item: {
          ...baseItem(RunId.make("run-5-stream"), 10),
          status: "running",
          id: TurnItemId.make("a5-stream"),
          type: "assistant_message",
          messageId: MessageId.make("a5-stream"),
          text: "[[no-re",
          streaming: true,
        },
        position: 9,
        visibility: "local" as const,
        sourceThreadId: threadId,
        sourceItemId: TurnItemId.make("a5-stream"),
      },
    ],
    optimisticMessages: [],
  });
  const codeContainer = document.createElement("div");
  codeContainer.style.cssText =
    "height: 700px; width: 900px; display: flex; flex-direction: column;";
  await using codeScreen = await render(
    <MessagesTimeline
      {...commonProps}
      timelineEntries={[...timelineEntries, ...streamingPrefixEntries]}
      presentation="standard"
      listRef={createRef<LegendListRef | null>()}
    />,
    { container: codeContainer },
  );
  await expect.element(codeScreen.getByText(/Nightly deploy succeeded\./)).toBeVisible();
  expect(codeScreen.container.querySelector('[data-message-id="a1"]')?.textContent).toContain(
    "[[no-reply]]",
  );
  expect(codeScreen.container.textContent).not.toContain("[[no-re\n");
  expect(
    codeScreen.container.querySelector('[data-message-id="a5-stream"]')?.textContent ?? "",
  ).not.toContain("[[no-re");
  expect(
    codeScreen.container.querySelector('[data-message-id="a2-wake"] [data-no-reply-note="true"]'),
  ).not.toBeNull();
  expect(codeScreen.container.querySelectorAll('[data-no-reply-note="true"]')).toHaveLength(3);
});
