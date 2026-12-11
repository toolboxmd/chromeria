import { promachosFailureNotices, promachosJobs } from "@t3tools/client-runtime/promachos/jobs";
import { promachosFailureLines } from "@t3tools/shared/promachosFailures";
import {
  buildThreadFeed,
  deriveThreadFeedPresentation,
} from "@t3tools/client-runtime/work-log/thread-feed";
import {
  EnvironmentId,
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
import { act, createContext, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it, vi } from "vite-plus/test";

vi.mock("@effect/atom-react", () => ({
  useAtomValue: (_atom: unknown, selector?: (value: unknown) => unknown) => {
    const thread = { projection: { subagents: [] } };
    return selector ? selector(thread) : thread;
  },
}));

vi.mock("gt-react-native", () => ({
  useGT: () => (strings: TemplateStringsArray) => strings.join(""),
  useLocale: () => "en-US",
}));

vi.mock("react-native", () => ({
  Pressable: (props: {
    children?: ReactNode;
    onPress?: () => void;
    accessibilityLabel?: string;
    disabled?: boolean;
  }) => (
    <button
      type="button"
      aria-label={props.accessibilityLabel}
      disabled={props.disabled}
      onClick={props.onPress}
    >
      {props.children}
    </button>
  ),
  View: (props: { children?: ReactNode; accessibilityLabel?: string }) => (
    <div aria-label={props.accessibilityLabel}>{props.children}</div>
  ),
}));

vi.mock("../../components/ui/AppSymbol", () => ({
  SymbolView: (props: { name: string }) => <span data-symbol={props.name} />,
}));

vi.mock("../../components/ui/AppText", () => ({
  AppText: (props: { children?: ReactNode; numberOfLines?: number; className?: string }) => (
    <span data-lines={props.numberOfLines} className={props.className}>
      {props.children}
    </span>
  ),
}));

vi.mock("../../state/threads", () => ({
  environmentThreadDetails: { threadAtom: () => ({}), quietThreadAtom: () => ({}) },
}));

vi.mock("../threads/thread-work-log", () => ({
  ShimmeringWorkContent: (props: { label: string }) => <span>{props.label}</span>,
}));

vi.mock("../threads/useOpenThreadLink", () => ({
  useOpenThreadLink: () => vi.fn(),
}));

vi.mock("./PromachosBubbles", () => ({
  feedRowClassName: () => "",
  PromachosChatContext: createContext(true),
}));

import { ThreadStatusLine } from "../threads/thread-context-divider";
import { PromachosNoticeLine } from "./PromachosStatusLine";
import {
  PROMACHOS_NOTICE_ROW_PREFIX,
  promachosFeedRows,
  promachosRunIds,
  promachosWorkGroupIds,
} from "./promachosFeed";
import { promachosLiveLineModel } from "./promachosThread";

const threadId = ThreadId.make("thread-phone-live");
const runId = RunId.make("run-phone-live");
const at = (minute: number) =>
  DateTime.makeUnsafe(`2026-12-10T10:${String(minute).padStart(2, "0")}:00.000Z`);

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

/** The web render test's thread: a Run group over two rounds, a watched PR, a silent failure. */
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
  let ordinal = 0;
  const timed = (minute: number) => ({
    ordinal: ++ordinal,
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
  const notification = (id: string, minute: number, summary: string) => ({
    ...base,
    ...timed(minute),
    id: TurnItemId.make(id),
    type: "notification" as const,
    source: { kind: "monitor" as const },
    outcome: "completed" as const,
    summary,
  });
  const status = (id: string, minute: number, kind: string, text: string, job: object) => ({
    ...base,
    ...timed(minute),
    id: TurnItemId.make(id),
    type: "dynamic_tool" as const,
    toolName: "mcp__t3-code__send_to_user",
    input: { message: text, status: { kind } },
    output: { statusLine: { kind, text, job } },
  });
  const round1 = ["r1-a", "r1-b", "r1-c"].map((id) => subagent(id, "completed", 1, "group-1"));
  const round2 = [
    subagent("r2-a", "completed", 11, "group-2"),
    subagent("r2-b", "running", 11, "group-2"),
    subagent("r2-c", "running", 11, "group-2"),
  ];
  const failed = subagent("fail", "failed", 20);
  const turnItems = [
    {
      ...base,
      ...timed(0),
      id: TurnItemId.make("user-1"),
      type: "user_message" as const,
      createdBy: "user" as const,
      creationSource: "mobile" as const,
      messageId: MessageId.make("user-1"),
      inputIntent: "turn_start" as const,
      text: "Get three reviews on the release notes and watch the PR.",
      attachments: [],
    },
    ...round1.map((task) => subagentItem(task, 1)),
    status("status-r1", 4, "done", "Round 1 reviews are in", { kind: "run_group", id: "group-1" }),
    notification("pr-checks", 5, "Checks passed on #42"),
    notification("pr-changes", 6, "Changes requested on #42"),
    notification("pr-merged", 9, "Pull request #42 merged"),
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
  ] as ReadonlyArray<OrchestrationV2TurnItem>;
  const projection = {
    subagents: [...round1, ...round2, failed],
    turnItems,
    runs: [{ id: runId, ordinal: 1, status: "completed" as const }],
    providerThreads: [],
    thread: { pullRequests: [], activeProviderThreadId: null },
  } as unknown as Parameters<typeof promachosJobs>[0];
  return { projection, turnItems };
}

function mount(node: ReactNode) {
  const host = document.createElement("div");
  document.body.appendChild(host);
  const root = createRoot(host);
  act(() => root.render(node));
  return {
    host,
    [Symbol.dispose]() {
      act(() => root.unmount());
      host.remove();
    },
  };
}

describe("mobile Promachos live line and failure lines", () => {
  it("keeps the needs-you card and status lines, hides task and wake rows, and shows a red failure line and the live line", () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    const { projection, turnItems } = syntheticThread();
    const feed = buildThreadFeed(
      turnItems.map((item, position) => ({
        item,
        position,
        visibility: "local" as const,
        sourceThreadId: threadId,
        sourceItemId: item.id,
      })),
    );
    const rows = promachosFeedRows(
      deriveThreadFeedPresentation(feed, null, promachosRunIds(feed), promachosWorkGroupIds(feed)),
      promachosFailureNotices({
        thread: {
          promachosFailureLines: promachosFailureLines({
            ...projection,
            visibleTurnItems: turnItems.map((item) => ({ item })),
          } as unknown as Parameters<typeof promachosFailureLines>[0]),
        },
      }),
    );
    const notices = rows.flatMap((row) =>
      row.type === "thinking" && row.id.startsWith(PROMACHOS_NOTICE_ROW_PREFIX)
        ? [row.promachosNotice!]
        : [],
    );
    expect(notices.map((notice) => [notice.label, notice.alert === true])).toEqual([
      ["Round 1 reviews are in", false],
      ["Round 2 reviews started", false],
      ["Fix the flaky test failed", true],
    ]);
    expect(
      rows.some(
        (row) =>
          row.type === "activity-group" &&
          row.activities.some((activity) => activity.projectedItem.item.type === "secret_request"),
      ),
    ).toBe(true);

    {
      using failure = mount(
        <PromachosNoticeLine
          notice={notices.at(-1)!}
          environmentId={EnvironmentId.make("env-local")}
          threadId={threadId}
        />,
      );
      const label = failure.host.querySelector("[data-lines='1']");
      expect(label?.textContent).toBe("Fix the flaky test failed");
      expect(label?.className).toContain("text-danger-foreground");
    }

    const onStop = vi.fn();
    const model = promachosLiveLineModel(promachosJobs(projection), {
      action: {
        label: "Stop",
        accessibilityLabel: "Stop background work",
        disabled: false,
        onPress: onStop,
      },
    });
    expect(promachosLiveLineModel([], model!)).toBeNull();
    using live = mount(<ThreadStatusLine line={model!} iconColor="gray" />);
    expect(live.host.textContent).toContain(
      "Working on 1 thing · Review the release notes: Round 2 reviews started",
    );
    act(() =>
      live.host.querySelector<HTMLButtonElement>("[aria-label='Stop background work']")!.click(),
    );
    expect(onStop).toHaveBeenCalledOnce();
  });
});
