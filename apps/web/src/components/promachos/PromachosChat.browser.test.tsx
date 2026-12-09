import "~/index.css";

import { type LegendListRef } from "@legendapp/list/react";
import { MessageId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { createRef, useState } from "react";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../../test/render";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { MessagesTimeline } from "../chat/MessagesTimeline";
import { PromachosInlineCard, PromachosInlineCardHost } from "./PromachosChat";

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

it("reveals only Reply and the time under his messages on hover", async () => {
  const threadId = ThreadId.make("thread-hover-meta");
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

  // His reply and a message he sent with `send_to_user` are both bubbles with the same row.
  for (const [text, messageId] of [
    ["All checks passed.", "answer"],
    ["Here is the draft.", "sent"],
  ] as const) {
    const bubble = screen.getByText(text);
    await expect.element(bubble).toBeVisible();
    const meta = bubble
      .element()
      .closest(".group\\/assistant")!
      .querySelector<HTMLElement>("[data-promachos-assistant-meta]")!;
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
});
