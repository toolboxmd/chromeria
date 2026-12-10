import {
  EnvironmentId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import {
  buildThreadFeed,
  deriveThreadFeedPresentation,
} from "@t3tools/client-runtime/work-log/thread-feed";
import * as DateTime from "effect/DateTime";
import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";

const openThreadLinkMock = vi.fn();
const state = {
  subagents: [] as ReadonlyArray<{
    readonly id: NodeId;
    readonly childThreadId: ThreadId | null;
    readonly remoteChild?: undefined;
  }>,
};

vi.mock("@effect/atom-react", () => ({
  useAtomValue: (_atom: unknown, selector?: (value: unknown) => unknown) => {
    const thread = { projection: { subagents: state.subagents } };
    return selector ? selector(thread) : thread;
  },
}));

vi.mock("gt-react-native", () => ({
  useGT: () => (strings: TemplateStringsArray) => strings.join(""),
  useLocale: () => "en-US",
}));

vi.mock("react-native", () => ({
  Pressable: (props: { children?: ReactNode; onPress?: () => void }) => (
    <button type="button" onClick={props.onPress}>
      {props.children}
    </button>
  ),
  View: (props: { children?: ReactNode }) => <div>{props.children}</div>,
}));

vi.mock("../../components/ui/AppSymbol", () => ({
  SymbolView: (props: { name: string }) => <span data-symbol={props.name} />,
}));

vi.mock("../../components/ui/AppText", () => ({
  AppText: (props: { children?: ReactNode; numberOfLines?: number }) => (
    <span data-lines={props.numberOfLines}>{props.children}</span>
  ),
}));

vi.mock("../../state/threads", () => ({
  environmentThreadDetails: { threadAtom: () => ({}) },
}));

vi.mock("../threads/thread-work-log", () => ({
  ShimmeringWorkContent: (props: { label: string }) => <span>{props.label}</span>,
}));

vi.mock("../threads/useOpenThreadLink", () => ({
  useOpenThreadLink: () => openThreadLinkMock,
}));

import { PromachosNoticeLine } from "./PromachosStatusLine";
import {
  PROMACHOS_NOTICE_ROW_PREFIX,
  promachosFeedRows,
  promachosRunIds,
  promachosWorkGroupIds,
} from "./promachosFeed";

describe("mobile Promachos status lines", () => {
  it("renders status lines as quiet one-line notices in Promachos mode and keeps them as normal tool rows in Code view", () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    openThreadLinkMock.mockReset();
    const envId = EnvironmentId.make("env-local");
    const threadId = ThreadId.make("thread-phone");
    const childThreadId = ThreadId.make("thread-child-1");
    const taskId = NodeId.make("task-1");
    const runId = RunId.make("run-phone");
    state.subagents = [{ id: taskId, childThreadId }];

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

    const items: ReadonlyArray<OrchestrationV2TurnItem> = [
      {
        ...base,
        id: TurnItemId.make("u-1"),
        ordinal: 1,
        type: "user_message",
        createdBy: "user",
        creationSource: "mobile",
        messageId: MessageId.make("u-1"),
        inputIntent: "turn_start",
        text: "Run the fix",
        attachments: [],
      },
      {
        ...base,
        id: TurnItemId.make("cmd-1"),
        ordinal: 2,
        type: "command_execution",
        input: "vp test run",
      },
      {
        ...base,
        id: TurnItemId.make("status-1"),
        ordinal: 3,
        type: "dynamic_tool",
        toolName: "mcp__t3-code__send_to_user",
        input: {
          message: "Fade fix is live in TestFlight 43",
          status: { kind: "done", job: taskId },
        },
        output: {
          statusLine: {
            kind: "done",
            text: "Fade fix is live in TestFlight 43",
            job: { kind: "delegated_task", id: taskId },
          },
        },
      },
      {
        ...base,
        id: TurnItemId.make("a-1"),
        ordinal: 4,
        type: "assistant_message",
        messageId: MessageId.make("a-1"),
        text: "All done.",
        streaming: false,
      },
    ];

    const feed = buildThreadFeed(
      items.map((item, position) => ({
        item,
        position,
        visibility: "local" as const,
        sourceThreadId: threadId,
        sourceItemId: item.id,
      })),
    );

    // Code view keeps the status line as a normal tool activity inside an activity-group, not a bubble.
    expect(feed.some((entry) => entry.type === "sent-message")).toBe(false);
    const codeGroup = feed.find((entry) => entry.type === "activity-group");
    expect(codeGroup?.type).toBe("activity-group");
    if (codeGroup?.type === "activity-group") {
      expect(codeGroup.activities.map((a) => a.projectedItem.item.id)).toContain(
        TurnItemId.make("status-1"),
      );
    }

    // Promachos feed expands the work group and surfaces one quiet notice row.
    const presentationRows = deriveThreadFeedPresentation(
      feed,
      null,
      promachosRunIds(feed),
      promachosWorkGroupIds(feed),
    );
    const promachosRows = promachosFeedRows(presentationRows);
    const noticeRows = promachosRows.filter(
      (entry) => entry.type === "thinking" && entry.id.startsWith(PROMACHOS_NOTICE_ROW_PREFIX),
    );
    expect(noticeRows).toHaveLength(1);
    const noticeRow = noticeRows[0]!;
    expect(noticeRow.type).toBe("thinking");
    if (noticeRow.type !== "thinking" || noticeRow.promachosNotice === undefined) {
      throw new Error("Expected a Promachos notice row");
    }

    const host = document.createElement("div");
    document.body.appendChild(host);
    const root = createRoot(host);
    try {
      act(() => {
        root.render(
          <PromachosNoticeLine
            notice={noticeRow.promachosNotice!}
            environmentId={envId}
            threadId={threadId}
          />,
        );
      });
      const text = host.querySelector("[data-lines='1']");
      expect(text?.textContent).toBe("Fade fix is live in TestFlight 43");
      expect(host.querySelector("[data-symbol='checkmark']")).not.toBeNull();
      const button = host.querySelector("button");
      expect(button).not.toBeNull();
      act(() => {
        button?.click();
      });
      expect(openThreadLinkMock).toHaveBeenCalledWith({
        environmentId: envId,
        threadId: childThreadId,
      });
    } finally {
      act(() => {
        root.unmount();
      });
      host.remove();
    }
  });
});
