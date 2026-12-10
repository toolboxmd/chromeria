import "~/index.css";

import type { PromachosJob } from "@t3tools/client-runtime/promachos/jobs";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, NodeId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({ subagents: [] as unknown[] }));

vi.mock("../../state/threads", async (original) => {
  const { Atom } = await import("effect/reactivity");
  return {
    ...(await original<typeof import("../../state/threads")>()),
    environmentThreadDetails: {
      ...(await original<typeof import("../../state/threads")>()).environmentThreadDetails,
      threadAtom: () => Atom.make({ projection: { subagents: state.subagents } }),
    },
  };
});

vi.mock("../../state/environments", async (original) => ({
  ...(await original<typeof import("../../state/environments")>()),
  useConnectedEnvironmentIds: () => [],
}));

import { render } from "../../../test/render";
import { selectThreadRightPanelState, useRightPanelStore } from "../../rightPanelStore";
import { ThreadNow } from "../chat/ThreadNow";
import { promachosLiveLineNowItem } from "./PromachosLiveLine";

const parentRef = scopeThreadRef(EnvironmentId.make("test"), ThreadId.make("parent"));
const at = DateTime.makeUnsafe("2026-12-10T10:00:00Z");
const agent = (id: string, fields: object) => ({
  threadId: parentRef.threadId,
  id: NodeId.make(id),
  origin: "app_owned",
  driver: "codex",
  providerInstanceId: "codex",
  title: "Review the release notes",
  prompt: "Review the release notes",
  modelSelection: undefined,
  status: "running",
  result: null,
  startedAt: at,
  completedAt: null,
  updatedAt: at,
  ...fields,
});

function setup() {
  state.subagents = [
    agent("m1", { childThreadId: ThreadId.make("child-m1"), model: "gpt-local" }),
    agent("m2", {
      childThreadId: null,
      model: "grok-remote",
      remoteChild: {
        environmentId: EnvironmentId.make("cavallo"),
        threadId: ThreadId.make("remote-child"),
        label: "cavallo",
      },
    }),
  ];
}

const jobs: ReadonlyArray<PromachosJob> = [
  {
    id: "sign-in",
    kind: "background",
    title: "Sign in to Linear",
    statusLine: null,
    needsUser: true,
    stopTaskIds: ["sign-in"],
    tasks: [],
  },
  {
    id: "group-1",
    kind: "run_group",
    title: `Review the release notes ${"and every linked design note ".repeat(8)}`,
    members: { running: 2, total: 2 },
    statusLine: null,
    needsUser: false,
    stopTaskIds: ["m1", "m2"],
    tasks: [
      { id: "m1", child: null },
      { id: "m2", child: null },
    ],
  },
  {
    // A provider's own subagent: no record here, only its child thread.
    id: "native-task",
    kind: "task",
    title: "Explore the repo",
    statusLine: null,
    needsUser: false,
    stopTaskIds: ["native-task"],
    tasks: [
      {
        id: "native-task",
        child: { threadId: ThreadId.make("child-native"), environmentId: null },
      },
    ],
  },
];

it("shows one job collapsed, lists every job on Details, and opens each task the way its rows do", async () => {
  setup();
  const onOpenThread = vi.fn();
  await using screen = await render(
    <div style={{ width: 420 }}>
      <ThreadNow
        attention={null}
        goal={null}
        work={promachosLiveLineNowItem({
          parentRef,
          jobs,
          stopDisabled: false,
          stopping: false,
          onStop: async () => {},
          onOpenThread,
        })}
      />
    </div>,
    { router: "/test/parent" },
  );

  const line = screen.getByText(/^Working on 3 things/);
  await expect.element(line).toBeVisible();
  // Collapsed: the job that needs the user leads; the long Run group waits behind Details.
  expect(line.element().textContent).toContain("Sign in to Linear: needs you");
  expect(line.element().textContent).not.toContain("Review the release notes");

  await screen.getByRole("button", { name: "Details" }).click();
  const dialog = screen.getByRole("dialog");
  await expect.element(dialog.getByText(/^Sign in to Linear: needs you$/)).toBeVisible();
  await expect.element(dialog.getByText(/: 2 of 2 running$/)).toBeVisible();

  await dialog.getByRole("button", { name: "gpt-local" }).click();
  expect(onOpenThread).toHaveBeenCalledWith(ThreadId.make("child-m1"));

  await screen.getByRole("button", { name: "Details" }).click();
  await screen.getByRole("dialog").getByRole("button", { name: "Explore the repo" }).click();
  expect(onOpenThread).toHaveBeenLastCalledWith(ThreadId.make("child-native"));

  await screen.getByRole("button", { name: "Details" }).click();
  await screen.getByRole("dialog").getByRole("button", { name: "grok-remote" }).click();
  // A remote child in an environment this client is not connected to opens as a linked read.
  expect(onOpenThread).toHaveBeenCalledTimes(2);
  await vi.waitFor(() =>
    expect(
      selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, parentRef).surfaces,
    ).toContainEqual(
      expect.objectContaining({
        kind: "linked-thread",
        environmentId: EnvironmentId.make("cavallo"),
        threadId: ThreadId.make("remote-child"),
      }),
    ),
  );
});
