import "~/index.css";
import {
  EnvironmentId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";
const state = vi.hoisted(() => ({ connected: [] as EnvironmentId[] }));
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useConnectedEnvironmentIds: () => state.connected,
}));
vi.mock(import("./CommandOutputPanel"), () => ({
  useCommandOutputStreaming: () => true,
  CommandOutputPanel: () => <div>Command output stream</div>,
}));

import { render } from "../../../test/render";
import { backgroundWorkNowItem } from "./ThreadActivityBanners";
import { ThreadNow } from "./ThreadNow";

it("opens full command details for short labels and keeps pending tasks current", async () => {
  const command = "python3 audit.py -j 6\n> scratch/audit.log 2>&1";
  const commandItem = (status: "running" | "completed") => ({
    id: TurnItemId.make("bash-1"),
    threadId: ThreadId.make("thread"),
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status,
    title: null,
    startedAt: null,
    completedAt: null,
    updatedAt: DateTime.makeUnsafe("2026-11-09T00:00:00Z"),
    type: "command_execution" as const,
    input: command,
    output: "Command running in background with ID: native-task",
  });
  const view = (
    description?: string,
    status: "running" | "completed" = "completed",
    explicitItem = true,
  ) => (
    <ThreadNow
      attention={null}
      syncPhase={null}
      goal={null}
      work={backgroundWorkNowItem({
        environmentId: EnvironmentId.make("test"),
        threadId: ThreadId.make("thread"),
        tasks: [
          {
            taskId: "native-task",
            itemId: explicitItem ? TurnItemId.make("bash-1") : undefined,
            kind: "command",
            description,
            command,
            awaited: true,
          },
        ],
        turnItems: [
          commandItem(status),
          {
            ...commandItem("running"),
            id: TurnItemId.make("native-match"),
            nativeItemRef: {
              driver: ProviderDriverKind.make("codex"),
              nativeId: "native-task",
              strength: "strong",
            },
            ordinal: 2,
          },
        ],
        stopDisabled: false,
        stopping: false,
        onStop: async () => undefined,
        onOpenThread: () => undefined,
        reachableEnvironments: new Set(),
      })}
    />
  );
  await using screen = await render(view("Audit"));
  await screen.getByRole("button", { name: "Details", exact: true }).click();
  await vi.waitFor(() => expect(page.getByRole("dialog").element().textContent).toContain(command));
  await expect.element(page.getByText("Command output stream")).not.toBeInTheDocument();

  await screen.rerender(view(command));
  await expect.element(page.getByRole("heading", { name: "Command", exact: true })).toBeVisible();
  await screen.rerender(view());
  await expect.element(page.getByRole("heading", { name: "Command", exact: true })).toBeVisible();

  await screen.rerender(view("Check remaining modules", "running"));
  await expect
    .element(page.getByRole("heading", { name: "Check remaining modules" }))
    .toBeVisible();
  await expect.element(page.getByText("Command output stream")).toBeVisible();
  await screen.rerender(view("Native fallback", "completed", false));
  await expect.element(page.getByText("Command output stream")).toBeVisible();
  await page.getByRole("button", { name: "Close", exact: true }).click();
  await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
});

it("gives a subagent the same status as the background work line", async () => {
  await using screen = await render(
    <ThreadNow
      attention={null}
      syncPhase={null}
      goal={null}
      work={backgroundWorkNowItem({
        environmentId: EnvironmentId.make("test"),
        threadId: ThreadId.make("thread"),
        tasks: [
          {
            taskId: "subagent-task",
            kind: "subagent",
            description: "Review refactor diffs",
            childThreadId: ThreadId.make("child"),
          },
        ],
        turnItems: [],
        stopDisabled: false,
        stopping: false,
        onStop: async () => undefined,
        onOpenThread: () => undefined,
        reachableEnvironments: new Set(),
      })}
    />,
  );
  await expect.element(page.getByText("Waiting · Review refactor diffs")).toBeVisible();
  await screen.getByRole("button", { name: "Details", exact: true }).click();
  await expect
    .element(page.getByRole("dialog").getByText("Waiting", { exact: true }))
    .toBeVisible();
});

it.each([
  { name: "offers a linked read for initial background work", followup: false, connected: false },
  {
    name: "opens the source viewer for sparse negotiated follow-up work",
    followup: true,
    connected: false,
  },
  {
    name: "opens the destination thread for connected follow-up work",
    followup: true,
    connected: true,
  },
])("$name", async ({ followup, connected }) => {
  state.connected = connected ? [EnvironmentId.make("boat")] : [];
  const remoteItemId = TurnItemId.make("subagent-item-1");
  const subagentId = NodeId.make("subagent-1");
  const onOpenThread = vi.fn();
  await using screen = await render(
    <ThreadNow
      attention={null}
      syncPhase={null}
      goal={null}
      work={backgroundWorkNowItem({
        environmentId: EnvironmentId.make("mac"),
        threadId: ThreadId.make("parent"),
        tasks: [
          {
            ...(followup
              ? { taskId: subagentId }
              : { taskId: "remote-task", itemId: remoteItemId }),
            kind: "subagent",
            description: "Implement Anzen",
            // As derivePendingBackgroundWork emits an attached remote child.
            childThreadId: ThreadId.make("remote-child"),
            childEnvironmentId: EnvironmentId.make("boat"),
          },
        ],
        turnItems: [
          {
            id: remoteItemId,
            threadId: ThreadId.make("parent"),
            runId: null,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: followup ? "completed" : "running",
            title: "Implement Anzen",
            startedAt: null,
            completedAt: null,
            updatedAt: DateTime.makeUnsafe("2026-11-09T00:00:00Z"),
            type: "subagent",
            subagentId,
            origin: "app_owned",
            driver: ProviderDriverKind.make("remote"),
            providerInstanceId: ProviderInstanceId.make("remote"),
            childThreadId: null,
            remoteChild: {
              environmentId: EnvironmentId.make("boat"),
              threadId: ThreadId.make("remote-child"),
              label: "Boat",
              ...(followup
                ? {
                    launch: {
                      lifecycleVersion: 1,
                      requestNamespace: "delegation",
                      clientRequestId: "request",
                      linkIdentity: "link",
                      projectId: ProjectId.make("destination-project"),
                      title: "Implement Anzen",
                      delegatedFrom: {
                        environmentId: EnvironmentId.make("mac"),
                        threadId: ThreadId.make("parent"),
                        title: "Parent",
                      },
                    },
                  }
                : {}),
            },
            prompt: "",
            result: null,
          },
        ],
        stopDisabled: false,
        stopping: false,
        onStop: async () => undefined,
        onOpenThread,
        reachableEnvironments: new Set(),
      })}
    />,
  );
  await screen.getByRole("button", { name: "Details", exact: true }).click();
  const open = page.getByRole("dialog").getByRole("button", { name: "Open subagent" });
  await expect.element(open).toBeVisible();
  await open.click();
  if (connected) {
    expect(onOpenThread).toHaveBeenCalledWith(
      ThreadId.make("remote-child"),
      EnvironmentId.make("boat"),
    );
  } else {
    if (followup) {
      await expect.element(page.getByRole("dialog", { name: "Implement Anzen" })).toBeVisible();
    }
    expect(onOpenThread).not.toHaveBeenCalled();
  }
});
