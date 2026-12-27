import { act, render } from "../../../test/render";
import { cloneElement, type ReactElement, type ReactNode } from "react";
import { EnvironmentId, NodeId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { PeerTaskSnapshot } from "@t3tools/contracts/peerTask";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import * as DateTime from "effect/DateTime";
import { expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({
  subagents: [] as unknown[],
  configs: new Map<string, unknown>(),
  connected: [] as EnvironmentId[],
  queries: [] as unknown[],
}));

vi.mock("../../state/threads", async () => {
  const { Atom } = await import("effect/reactivity");
  return {
    environmentThreadDetails: {
      threadAtom: () => Atom.make({ projection: { subagents: state.subagents } }),
      threadOutlineAtom: () => Atom.make({ projection: { subagents: state.subagents } }),
    },
  };
});

vi.mock("../../state/entities", () => {
  return {
    useServerConfigs: () => state.configs,
    useThreadShell: () => null,
    useProject: () => null,
  };
});

vi.mock("../../state/environments", async (original) => ({
  ...(await original<typeof import("../../state/environments")>()),
  useConnectedEnvironmentIds: () => state.connected,
}));

vi.mock("../ChatMarkdown", () => ({ default: ({ text }: { text: string }) => text }));

vi.mock("../ui/tooltip", () => ({
  Tooltip: ({ children }: { children: ReactNode }) => children,
  TooltipTrigger: ({ render, children }: { render: ReactElement; children: ReactNode }) =>
    cloneElement(render, {}, children),
  TooltipPopup: () => null,
}));

vi.mock("../../state/remoteTasks", async () => {
  const { Atom, AsyncResult } = await import("effect/reactivity");
  return {
    remoteTasks: {
      view: (input: unknown) => {
        state.queries.push(input);
        return Atom.make(
          AsyncResult.success({
            taskId: "remote-agent",
            environmentId: "cavallo",
            threadId: "remote-child",
            snapshot: {
              sequence: 1,
              executionSettled: false,
              pendingQuestions: 0,
              requests: [],
              title: "Source inspected work",
              observedAt: "2026-10-17T00:00:00Z",
              workState: "working",
              pendingChildren: 1,
              queuedRuns: 2,
              requestCount: 0,
              recoveryWaiting: false,
              incomplete: false,
            } satisfies PeerTaskSnapshot,
            childrenTruncated: false,
            children: [],
            messages: [{ id: "source-message", role: "assistant", text: "Read through A" }],
            nextCursor: null,
            nextTextOffset: null,
          }),
        );
      },
      stop: { permissionAtom: () => Atom.make(false) },
    },
  };
});
vi.mock("../../state/use-atom-command", () => ({ useAtomCommand: () => vi.fn() }));
vi.mock("../ui/dialog", () => ({
  Dialog: ({ children }: { children: ReactNode }) => children,
  DialogPopup: ({ children }: { children: ReactNode }) => children,
  DialogTitle: ({ children }: { children: ReactNode }) => children,
}));
import { selectThreadRightPanelState, useRightPanelStore } from "../../rightPanelStore";
import {
  NotificationSubagentOpenButton,
  SubagentNotificationLink,
  SubagentTurnItemLink,
} from "./V2LifecycleRow";
import { TimelineRowCtx } from "./timelineRowContext";

/** The transcript card reads row state the timeline provides; these cases need none of it. */
const inTimelineRow = (element: ReactElement) => (
  <TimelineRowCtx value={{} as never}>{element}</TimelineRowCtx>
);

const remoteAgent = {
  threadId: ThreadId.make("parent"),
  id: NodeId.make("remote-agent"),
  childThreadId: null,
  remoteChild: {
    environmentId: EnvironmentId.make("cavallo"),
    threadId: ThreadId.make("remote-child"),
    label: "cavallo",
  },
  origin: "app_owned",
  driver: "cursor",
  providerInstanceId: "cursor",
  title: "Remote roast",
  prompt: "Roast the draft",
  model: "grok-4.7",
  modelSelection: undefined,
  status: "completed",
  progress: null,
  result: "Done",
  startedAt: DateTime.makeUnsafe("2026-09-16T12:00:00Z"),
  completedAt: DateTime.makeUnsafe("2026-09-16T12:01:00Z"),
  updatedAt: DateTime.makeUnsafe("2026-09-16T12:01:00Z"),
};

const parentRef = scopeThreadRef(EnvironmentId.make("test"), ThreadId.make("parent"));

/** The read-only views of remote threads open in the parent's right panel. */
const readOnlyViews = () =>
  selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, parentRef).surfaces.filter(
    (surface) => surface.kind === "linked-thread",
  );
const remoteChildReadOnlyView = {
  kind: "linked-thread",
  viaEnvironmentId: EnvironmentId.make("test"),
  environmentId: EnvironmentId.make("cavallo"),
  threadId: ThreadId.make("remote-child"),
  label: "cavallo",
};

it("opens a remote delegated task's notification card in its own environment", async () => {
  using _cleanup = {
    [Symbol.dispose]: () => {
      vi.restoreAllMocks();
      vi.unstubAllGlobals();
    },
  };

  state.subagents = [];
  state.configs = new Map();
  state.connected = [];
  state.queries = [];

  await using screen = await render(null);
  const container = screen.container;
  function buttonsByLabel(label: string) {
    return [...container.querySelectorAll("button")].filter(
      (button) => button.getAttribute("aria-label") === label,
    );
  }

  state.subagents = [remoteAgent];
  state.configs = new Map([["cavallo", {}]]);
  state.connected = [EnvironmentId.make("cavallo")];
  const onOpenThread = vi.fn();
  await act(async () => {
    screen.rerender(
      inTimelineRow(
        <SubagentNotificationLink
          parentRef={parentRef}
          subagentId={NodeId.make("remote-agent")}
          outcome="completed"
          createdAt="2026-09-16T12:02:00Z"
          timestampFormat="locale"
          onOpenThread={onOpenThread}
          fallback={<span>fallback</span>}
        />,
      ),
    );
  });
  const buttons = buttonsByLabel("Open Remote roast");
  expect(buttons).toHaveLength(1);
  await act(async () => buttons[0]!.click());
  expect(onOpenThread).toHaveBeenCalledWith(
    ThreadId.make("remote-child"),
    EnvironmentId.make("cavallo"),
  );
});

it("opens a remote notification read-only until the client connects there", async () => {
  using _cleanup = {
    [Symbol.dispose]: () => {
      vi.restoreAllMocks();
      vi.unstubAllGlobals();
    },
  };

  state.subagents = [];
  state.configs = new Map();
  state.connected = [];
  state.queries = [];
  useRightPanelStore.setState({ byThreadKey: {} });

  await using screen = await render(null);
  const container = screen.container;
  function buttonsByLabel(label: string) {
    return [...container.querySelectorAll("button")].filter(
      (button) => button.getAttribute("aria-label") === label,
    );
  }

  state.subagents = [remoteAgent];
  const onOpenThread = vi.fn();
  const rerender = () =>
    act(async () => {
      screen.rerender(
        <NotificationSubagentOpenButton
          parentRef={parentRef}
          subagentId={NodeId.make("remote-agent")}
          onOpenThread={onOpenThread}
        />,
      );
    });
  await rerender();
  const readOnlyButtons = buttonsByLabel("Open subagent thread");
  expect(readOnlyButtons).toHaveLength(1);
  await act(async () => readOnlyButtons[0]!.click());
  expect(onOpenThread).not.toHaveBeenCalled();
  expect(readOnlyViews()).toEqual([expect.objectContaining(remoteChildReadOnlyView)]);

  // The connection summary publishes a new snapshot when membership changes.
  state.configs = new Map([["cavallo", {}]]);
  state.connected = [EnvironmentId.make("cavallo")];
  await rerender();
  const buttons = buttonsByLabel("Open subagent thread");
  expect(buttons).toHaveLength(1);
  await act(async () => buttons[0]!.click());
  expect(onOpenThread).toHaveBeenCalledWith(
    ThreadId.make("remote-child"),
    EnvironmentId.make("cavallo"),
  );

  expect(readOnlyViews()).toHaveLength(1);
});

const entries = ["transcript", "notification"] as const;
it.each(
  [
    { connected: false, cached: false },
    { connected: false, cached: true },
    { connected: true, cached: true },
  ].flatMap((connection) => entries.map((entry) => ({ ...connection, entry }))),
)(
  "opens a negotiated job from $entry when B connected=$connected cached=$cached",
  async ({ connected, cached, entry }) => {
    using _cleanup = {
      [Symbol.dispose]: () => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
      },
    };

    state.subagents = [];
    state.configs = new Map();
    state.connected = [];
    state.queries = [];

    await using screen = await render(null);
    const container = screen.container;
    function buttonsByLabel(label: string) {
      return [...container.querySelectorAll("button")].filter(
        (button) => button.getAttribute("aria-label") === label,
      );
    }
    state.subagents = [
      {
        ...remoteAgent,
        remoteChild: { ...remoteAgent.remoteChild, launch: { lifecycleVersion: 1 } },
      },
    ];
    if (cached) state.configs.set("cavallo", {});
    if (connected) state.connected = [EnvironmentId.make("cavallo")];
    const onOpenThread = vi.fn();
    const common = { parentRef, subagentId: NodeId.make("remote-agent"), onOpenThread };
    await act(async () => {
      screen.rerender(
        entry === "transcript" ? (
          inTimelineRow(
            <SubagentNotificationLink
              {...common}
              outcome="completed"
              createdAt="2026-09-16T12:02:00Z"
              timestampFormat="locale"
              fallback={<span>fallback</span>}
            />,
          )
        ) : (
          <NotificationSubagentOpenButton {...common} />
        ),
      );
    });
    const button = buttonsByLabel(
      entry === "transcript" ? "Open Remote roast" : "Open subagent thread",
    )[0];
    expect(button).toBeDefined();
    await act(async () => button!.click());
    if (connected) {
      expect(onOpenThread).toHaveBeenCalledWith(
        ThreadId.make("remote-child"),
        EnvironmentId.make("cavallo"),
      );
      expect(state.queries).toEqual([]);
      return;
    }
    expect(onOpenThread).not.toHaveBeenCalled();
    expect(state.queries).toContainEqual({
      environmentId: EnvironmentId.make("test"),
      input: {
        parentThreadId: ThreadId.make("parent"),
        taskId: NodeId.make("remote-agent"),
        after: 0,
        textOffset: 0,
      },
    });
    expect(container.textContent).toContain("Read through A");
  },
);

it.each(
  [false, true].flatMap((connected) =>
    [false, true].flatMap((local) => entries.map((entry) => ({ connected, local, entry }))),
  ),
)(
  "retains local=$local $entry navigation with B connected=$connected",
  async ({ connected, local, entry }) => {
    using _cleanup = {
      [Symbol.dispose]: () => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
      },
    };

    state.subagents = [];
    state.configs = new Map();
    state.connected = [];
    state.queries = [];
    useRightPanelStore.setState({ byThreadKey: {} });

    await using screen = await render(null);
    const container = screen.container;
    function buttonsByLabel(label: string) {
      return [...container.querySelectorAll("button")].filter(
        (button) => button.getAttribute("aria-label") === label,
      );
    }
    state.subagents = [
      local
        ? {
            ...remoteAgent,
            childThreadId: ThreadId.make("local-child"),
            remoteChild: undefined,
          }
        : remoteAgent,
    ];
    if (connected) {
      state.configs.set("cavallo", {});
      state.connected = [EnvironmentId.make("cavallo")];
    }
    const onOpenThread = vi.fn();
    const common = { parentRef, subagentId: NodeId.make("remote-agent"), onOpenThread };
    await act(async () => {
      screen.rerender(
        entry === "transcript" ? (
          inTimelineRow(
            <SubagentNotificationLink
              {...common}
              outcome="completed"
              createdAt="2026-09-16T12:02:00Z"
              timestampFormat="locale"
              fallback={<span>fallback</span>}
            />,
          )
        ) : (
          <NotificationSubagentOpenButton {...common} />
        ),
      );
    });
    const buttons = buttonsByLabel(
      entry === "transcript" ? "Open Remote roast" : "Open subagent thread",
    );
    // An unconnected remote child opens upstream's read-only view through A from every entry.
    const readOnly = !local && !connected;
    expect(buttons).toHaveLength(1);
    await act(async () => buttons[0]!.click());
    expect(readOnlyViews()).toEqual(
      readOnly ? [expect.objectContaining(remoteChildReadOnlyView)] : [],
    );
    if (local) expect(onOpenThread.mock.calls[0]?.[0]).toBe(ThreadId.make("local-child"));
    else if (readOnly) expect(onOpenThread).not.toHaveBeenCalled();
    else
      expect(onOpenThread).toHaveBeenCalledWith(
        ThreadId.make("remote-child"),
        EnvironmentId.make("cavallo"),
      );
    expect(state.queries).toEqual([]);
  },
);

it("shows a follow-up's result on a task's turn item and notification rows", async () => {
  // The live record keeps the task's first result; the follow-up's own result is the latest.
  state.subagents = [
    {
      ...remoteAgent,
      childThreadId: ThreadId.make("local-child"),
      remoteChild: undefined,
      result: "READY",
      followUpResult: "NOTED",
    },
  ];
  state.configs = new Map();
  state.connected = [];
  const item = {
    id: "item-task",
    type: "subagent",
    subagentId: NodeId.make("remote-agent"),
    providerInstanceId: "cursor",
    origin: "app_owned",
    driver: "cursor",
    status: "completed",
    title: "Remote roast",
    prompt: "Roast the draft",
    progress: undefined,
    result: "NOTED",
    startedAt: remoteAgent.startedAt,
    completedAt: remoteAgent.completedAt,
    childThreadId: ThreadId.make("local-child"),
  } as never;
  await using screen = await render(
    inTimelineRow(
      <>
        <SubagentTurnItemLink parentRef={parentRef} item={item} onOpenThread={vi.fn()} />
        <SubagentNotificationLink
          parentRef={parentRef}
          subagentId={NodeId.make("remote-agent")}
          outcome="completed"
          createdAt="2026-09-16T12:02:00Z"
          timestampFormat="locale"
          onOpenThread={vi.fn()}
          fallback={<span>fallback</span>}
        />
      </>,
    ),
  );
  const rows = screen.container.querySelectorAll('[data-v2-item-type="subagent"]');
  expect(rows).toHaveLength(2);
  for (const row of rows) {
    expect(row.textContent).toContain("NOTED");
    expect(row.textContent).not.toContain("READY");
  }
});
