import "~/index.css";

import { type LegendListRef } from "@legendapp/list/react";
import { promachosFailureNotices, promachosJobs } from "@t3tools/client-runtime/promachos/jobs";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import {
  MessageId,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { createRef } from "react";
import { expect, it, vi } from "vite-plus/test";

import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { render } from "../../../test/render";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { MessagesTimeline } from "../chat/MessagesTimeline";
import { ThreadNow } from "../chat/ThreadNow";
import { promachosLiveLineNowItem } from "./PromachosLiveLine";

const threadId = ThreadId.make("thread-live-line");
const runId = RunId.make("run-live-line");
const at = (minute: number) =>
  DateTime.makeUnsafe(`2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`);
const prUrl = "https://github.com/example/app/pull/42";

function subagent(
  id: string,
  status: OrchestrationV2Subagent["status"],
  minute: number,
  runGroupId?: string,
): OrchestrationV2Subagent {
  return {
    id: NodeId.make(id),
    threadId,
    runId,
    parentNodeId: NodeId.make("root"),
    origin: "app_owned",
    createdBy: "agent",
    driver: ProviderDriverKind.make("codex"),
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerThreadId: null,
    childThreadId: ThreadId.make(`child-${id}`),
    nativeTaskRef: null,
    prompt: "Review the release notes",
    title: runGroupId === undefined ? "Fix the flaky test" : "Review the release notes",
    model: null,
    status,
    result: null,
    startedAt: at(minute),
    completedAt: status === "running" ? null : at(minute + 1),
    updatedAt: at(minute + 1),
    ...(runGroupId === undefined ? {} : { runGroupId: NodeId.make(runGroupId) }),
  } as OrchestrationV2Subagent;
}

/** One Promachos thread: a Run group of 3 over two rounds, a watched PR, a silent failure. */
function syntheticThread() {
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
  };
  const timed = (minute: number) => ({
    startedAt: at(minute),
    completedAt: at(minute),
    updatedAt: at(minute),
  });
  const subagentItem = (task: OrchestrationV2Subagent, minute: number) => ({
    ...base,
    ...timed(minute),
    status: task.status,
    id: TurnItemId.make(`item-${task.id}`),
    title: task.title,
    type: "subagent" as const,
    subagentId: task.id,
    origin: "app_owned" as const,
    driver: task.driver,
    providerInstanceId: task.providerInstanceId,
    childThreadId: task.childThreadId,
    prompt: task.prompt,
    result: null,
  });
  const notification = (id: string, minute: number, summary: string, monitor: boolean) => ({
    ...base,
    ...timed(minute),
    id: TurnItemId.make(id),
    type: "notification" as const,
    source: monitor
      ? { kind: "monitor" as const }
      : { kind: "delegated_task" as const, taskIds: [NodeId.make("r1-a")] },
    outcome: "completed" as const,
    summary,
  });
  const status = (id: string, minute: number, kind: string, text: string, job?: object) => ({
    ...base,
    ...timed(minute),
    id: TurnItemId.make(id),
    type: "dynamic_tool" as const,
    toolName: "mcp__t3-code__send_to_user",
    input: { message: text, status: { kind } },
    output: { structuredContent: { statusLine: { kind, text, ...(job ? { job } : {}) } } },
  });
  const round1 = ["r1-a", "r1-b", "r1-c"].map((id) => subagent(id, "completed", 1, "group-1"));
  const round2 = [
    subagent("r2-a", "completed", 11, "group-2"),
    subagent("r2-b", "running", 11, "group-2"),
    subagent("r2-c", "running", 11, "group-2"),
  ];
  const failed = subagent("fail", "failed", 20);
  const subagents = [...round1, ...round2, failed];
  const turnItems = [
    {
      ...base,
      ...timed(0),
      id: TurnItemId.make("user-1"),
      type: "user_message" as const,
      createdBy: "user" as const,
      creationSource: "web" as const,
      messageId: MessageId.make("user-1"),
      inputIntent: "turn_start" as const,
      text: "Get three reviews on the release notes and watch the PR.",
      attachments: [],
    },
    ...round1.map((task) => subagentItem(task, 1)),
    notification("group-1-done", 3, "Run group finished", false),
    status("status-r1", 4, "done", "Round 1 reviews are in", { kind: "run_group", id: "group-1" }),
    notification("pr-checks", 5, "Checks passed on #42", true),
    notification("pr-changes", 6, "Changes requested on #42", true),
    status("status-pr", 7, "changed", "PR 42 needs the wording fix", {
      kind: "pull_request",
      id: prUrl,
    }),
    notification("pr-merged", 9, "Pull request #42 merged", true),
    ...round2.map((task) => subagentItem(task, 11)),
    status("status-r2", 12, "started", "Round 2 reviews started", {
      kind: "run_group",
      id: "group-2",
    }),
    subagentItem(failed, 20),
    {
      ...base,
      ...timed(22),
      status: "pending" as const,
      id: TurnItemId.make("secret"),
      type: "secret_request" as const,
      label: "Release token",
      reason: "Needed to publish the notes",
      secretStatus: "pending" as const,
    },
  ] as unknown as ReadonlyArray<OrchestrationV2TurnItem>;
  const projection = {
    subagents,
    turnItems,
    visibleTurnItems: turnItems.map((item) => ({ item })),
    runs: [{ id: runId, ordinal: 1, status: "completed" as const }],
    providerThreads: [],
    // The PR merged, so its watch ended.
    thread: { pullRequests: [], activeProviderThreadId: null },
  } as unknown as Parameters<typeof promachosJobs>[0];
  const timelineEntries = deriveTimelineEntriesFromVisibleTurnItems({
    visibleTurnItems: turnItems.map((item, position) => ({
      item,
      position,
      visibility: "local" as const,
      sourceThreadId: threadId,
      sourceItemId: item.id,
    })),
    optimisticMessages: [],
  });
  return { projection, timelineEntries };
}

const timelineProps = (timelineEntries: ReturnType<typeof syntheticThread>["timelineEntries"]) => ({
  timelineEntries,
  onReplyToResponse: vi.fn(),
  isWorking: false,
  listRef: createRef<LegendListRef | null>(),
  latestRun: {
    runId,
    status: "completed" as const,
    startedAt: "2026-12-10T10:00:00.000Z",
    completedAt: "2026-12-10T10:22:00.000Z",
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
});

function container() {
  const element = document.createElement("div");
  element.style.cssText = "height: 900px; width: 900px; display: flex; flex-direction: column;";
  return element;
}

it("shows a quiet Promachos chat with status lines, a red failure line and the needs-you card, and leaves Code view unchanged", async () => {
  const { projection, timelineEntries } = syntheticThread();
  const promachosContainer = container();
  await using screen = await render(
    <MessagesTimeline
      presentation="promachos"
      promachosFailures={promachosFailureNotices({
        thread: {
          promachosFailureLines: promachosFailureLines(
            projection as unknown as Parameters<typeof promachosFailureLines>[0],
          ),
        },
      })}
      {...timelineProps(timelineEntries)}
    />,
    { container: promachosContainer },
  );

  await expect.element(screen.getByText("Release token")).toBeVisible();
  const lines = [
    ...promachosContainer.querySelectorAll<HTMLElement>("[data-promachos-notice-line]"),
  ].map((node) => ({
    tone: node.getAttribute("data-promachos-notice-tone"),
    text: node.textContent?.trim(),
    red: node.querySelector(".text-destructive") !== null,
  }));
  expect(lines).toEqual([
    { tone: "completed", text: "Round 1 reviews are in", red: false },
    { tone: "neutral", text: "PR 42 needs the wording fix", red: false },
    { tone: "running", text: "Round 2 reviews started", red: false },
    { tone: "failed", text: "Fix the flaky test failed", red: true },
  ]);
  for (const hidden of [
    "Run group finished",
    "Checks passed on #42",
    "Changes requested on #42",
    "Pull request #42 merged",
    "Review the release notes",
  ]) {
    expect(promachosContainer.textContent).not.toContain(hidden);
  }

  const codeContainer = container();
  await using _code = await render(<MessagesTimeline {...timelineProps(timelineEntries)} />, {
    container: codeContainer,
  });
  await vi.waitFor(() => expect(codeContainer.textContent).toContain("Release token"));
  expect(codeContainer.querySelectorAll("[data-promachos-notice-line]")).toHaveLength(0);
});

it("shows the live line in the background-work slot under a needs-you line and hides it at zero", async () => {
  const { projection } = syntheticThread();
  const onStop = vi.fn(async () => {});
  const liveLine = (jobs: ReturnType<typeof promachosJobs>) =>
    promachosLiveLineNowItem({
      parentRef: scopeThreadRef("environment-local" as never, threadId),
      jobs,
      stopDisabled: false,
      stopping: false,
      onStop,
      onOpenThread: vi.fn(),
    });
  const attention = { id: "needs-you", icon: null, title: "Drafter is asking you" };
  await using screen = await render(
    <ThreadNow attention={attention} work={liveLine(promachosJobs(projection))} goal={null} />,
  );

  await expect.element(screen.getByRole("alert")).toHaveTextContent("Drafter is asking you");
  const work = screen.getByText(/^Working on 1 thing/);
  await expect.element(work).toBeVisible();
  const line = work.element().closest<HTMLElement>("[data-thread-now-line]")!;
  expect(line.getAttribute("role")).toBeNull();
  expect(line.textContent).toContain("Review the release notes: Round 2 reviews started");
  await screen.getByRole("button", { name: "Stop", exact: true }).click();
  expect(onStop).toHaveBeenCalledOnce();

  expect(liveLine([])).toBeNull();
});
