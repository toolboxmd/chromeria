import { RegistryContext, useAtomValue } from "@effect/atom-react";
import * as Effect from "effect/Effect";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import {
  EnvironmentId,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId, ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_UNIFIED_SETTINGS, type UnifiedSettings } from "@t3tools/contracts/settings";
import { useSyncExternalStore } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { createModelCapabilities } from "@t3tools/shared/model";
import { act, render } from "../../../test/render";
import { ScheduledTasksSettings } from "./ScheduledTasksSettings";
import { ConfirmDialogHost } from "../ConfirmDialogHost";

const environmentId = EnvironmentId.make("laptop");
const projectId = ProjectId.make("project");
const otherProjectId = ProjectId.make("other-project");
const task: ScheduledTask = {
  id: ScheduledTaskId.make("nightly"),
  title: "Review issues",
  prompt: "Review open issues",
  enabled: true,
  schedule: { type: "interval", everyMs: 60_000 },
  projectId,
  threadId: ThreadId.make("older-thread"),
  sendMode: "queue",
  workspaceStrategy: { type: "root" },
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
  runtimeMode: "full-access",
  interactionMode: "default",
  createdBy: "user",
  creationSource: "web",
  createdAt: "2026-09-17T00:00:00.000Z",
  updatedAt: "2026-09-17T00:00:00.000Z",
  nextRunAt: null,
  lastRunAt: null,
  lastRunStatus: "never",
  lastRunError: null,
  runCount: 0,
};

// Stands in for the thread family read the editor makes when the shell lacks the bound thread.
const threadFamilyRead = {
  snapshotSequence: 1,
  threads: [
    {
      id: task.threadId,
      title: "Fix login bug",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.5" },
    },
  ],
};

const taskReaders = vi.hoisted(() => new Set<() => void>());
const state = vi.hoisted(() => ({
  connected: true,
  pendingPhase: null as "connecting" | "connected" | null,
  tasksLoaded: true,
  remove: vi.fn(),
  taskRows: [] as ScheduledTask[],
  get tasks() {
    return this.taskRows;
  },
  set tasks(rows: ScheduledTask[]) {
    this.taskRows = rows;
    for (const notify of taskReaders) notify();
  },
  secondary: false,
  projectScoped: false,
  providers: null as unknown as Atom.Writable<ReadonlyArray<ServerProvider>>,
  settings: null as unknown as UnifiedSettings,
  upsert: vi.fn(),
  prismRoles: false,
}));
const secondaryId = EnvironmentId.make("secondary");
const permissions = new Map<string, Atom.Writable<boolean>>();
type TaskList = { readonly tasks: ReadonlyArray<ScheduledTask>; readonly timeZone: string };
// The list each machine streams when several are in scope; unset machines are still loading.
const taskLists = new Map<string, Atom.Writable<AsyncResult.AsyncResult<TaskList>>>();
const tasksFailed = Atom.make(false);

function setup() {
  state.connected = true;
  state.pendingPhase = null;
  state.tasksLoaded = true;
  state.remove.mockReset().mockReturnValue(Effect.succeed({ id: task.id }));
  state.tasks = [task];
  state.secondary = false;
  state.projectScoped = false;
  state.providers = Atom.make<ReadonlyArray<ServerProvider>>([]);
  state.settings = DEFAULT_UNIFIED_SETTINGS;
  state.upsert.mockReset().mockReturnValue(Effect.succeed({ id: task.id }));
  state.prismRoles = false;
  permissions.clear();
  taskLists.clear();
  permissions.set(environmentId, Atom.make(true));
  permissions.set(secondaryId, Atom.make(true));
  permissions.set("", Atom.make(false));
}

function secondaryEnvironment() {
  return { ...environment(), environmentId: secondaryId, label: "Secondary" };
}

vi.mock(import("../../state/session"), async (original) => ({
  ...(await original()),
  readEnvironmentScope: () => true,
}));

function environment() {
  return {
    environmentId,
    label: "Laptop",
    entry: { target: { _tag: "PrimaryConnectionTarget" } },
    connection: { phase: state.pendingPhase ?? (state.connected ? "connected" : "disconnected") },
    serverConfig: state.connected
      ? {
          environment: {
            platform: "linux",
            capabilities: {
              oneTimeSchedules: true,
              ...(state.prismRoles ? { scheduledTaskPrismRoles: true } : {}),
            },
          },
        }
      : null,
  };
}

vi.mock(import("./SettingsScopeContext"), async (original) => {
  const scope = () => {
    const entry = environment();
    return {
      scope: state.projectScoped
        ? {
            kind: "project",
            label: "Project",
            members: [{ id: projectId, environmentId }],
            environmentIds: [environmentId],
          }
        : { kind: "all", label: "All", members: [], environmentIds: [environmentId] },
      environments: state.secondary ? [entry, secondaryEnvironment()] : [entry],
      connectedEnvironments: state.connected
        ? state.secondary
          ? [entry, secondaryEnvironment()]
          : [entry]
        : [],
      environment: entry,
      groups: [],
      target: null,
      targets: [],
    };
  };
  return {
    ...(await original()),
    useSettingsScope: scope as never,
  };
});
vi.mock(import("../../state/server"), async (original) => {
  const actual = await original();

  return {
    ...actual,
    providersIgnoringCheckedAtAtom: (() => state.providers) as never,
    serverEnvironment: {
      ...actual.serverEnvironment,
      // The list reads every environment's live tasks through atoms, not the query hook. A test
      // that streams a machine's list itself registers it with taskList first.
      scheduledTasksLive: (({ environmentId }: { environmentId: string }) =>
        taskLists.get(environmentId) ??
        Atom.make(AsyncResult.success({ tasks: state.tasks }))) as never,
      deleteScheduledTask: {
        ...actual.serverEnvironment.deleteScheduledTask,
        run: state.remove,
      },
      upsertScheduledTask: {
        ...actual.serverEnvironment.upsertScheduledTask,
        run: state.upsert,
        permissionAtom: (id: string | null) => permissions.get(id ?? "")!,
      },
    },
  };
});
vi.mock(import("../../state/threads"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    threadFamilies: { ...actual.threadFamilies, familyAtom: (() => threadFamilyRead) as never },
  };
});
function subscribeToTasks(notify: () => void) {
  taskReaders.add(notify);
  return () => void taskReaders.delete(notify);
}
// Mirrors the real query: a null request (disconnected environment) has no data, a changed list
// re-renders its readers, and a failed stream keeps its last list beside the error.
vi.mock(import("../../state/query"), async (original) => ({
  ...(await original()),
  useEnvironmentQuery: ((request: unknown) => {
    const tasks = useSyncExternalStore(subscribeToTasks, () => state.tasks);
    const failed = useAtomValue(tasksFailed) && request !== null && request !== threadFamilyRead;
    return {
      data:
        request === null || request === threadFamilyRead
          ? request
          : { tasks: state.tasksLoaded ? tasks : [] },
      error: failed ? "Connection lost" : null,
      isPending: false,
      isSuccess: request !== null && !failed,
      refresh: vi.fn(),
    };
  }) as never,
}));
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useEnvironment: ((id: EnvironmentId) =>
    id === secondaryId ? secondaryEnvironment() : environment()) as never,
}));
vi.mock(import("../../state/entities"), async (original) => ({
  ...(await original()),
  useProjects: (() => [
    { id: projectId, environmentId, title: "Project" },
    { id: otherProjectId, environmentId, title: "Other project" },
  ]) as never,
}));
vi.mock(import("../../hooks/useSettings"), async (original) => ({
  ...(await original()),
  useEnvironmentSettings: (() => state.settings) as never,
}));

function setupEffortTask() {
  setup();
  const selection = {
    ...task.modelSelection,
    options: [{ id: "reasoningEffort", value: "high" }],
  };
  // Fork: a task saved without a purpose must pick one before it saves again.
  state.tasks = [
    {
      ...task,
      threadId: null,
      modelSelection: selection,
      purposeIntent: { version: 1, intent: { type: "unscoped" } },
    },
  ];
  state.settings = { ...DEFAULT_UNIFIED_SETTINGS, defaultModelSelection: selection };
  state.providers = Atom.make<ReadonlyArray<ServerProvider>>([
    {
      instanceId: selection.instanceId,
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
      installed: true,
      version: null,
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: "2026-11-03T00:00:00.000Z",
      models: [
        {
          slug: selection.model,
          name: "GPT-5.4",
          isCustom: false,
          capabilities: createModelCapabilities({
            optionDescriptors: [
              {
                id: "reasoningEffort",
                label: "Reasoning effort",
                type: "select",
                options: [
                  { id: "low", label: "Low", isDefault: true },
                  { id: "high", label: "High" },
                ],
                currentValue: "low",
              },
            ],
          }),
        },
        { slug: "plain", name: "Plain model", isCustom: false, capabilities: null },
        { slug: "gpt-5.5", name: "Bound model", isCustom: false, capabilities: null },
      ],
      skills: [],
      slashCommands: [],
    },
  ]);
  return selection;
}

async function fillTitleAndPrompt() {
  await userEvent.fill(page.getByRole("textbox", { name: "Name" }), "Effort task");
  await userEvent.fill(page.getByRole("textbox", { name: "Prompt", exact: true }), "Review issues");
}

describe("ScheduledTasksSettings", () => {
  it("only deletes a scheduled task after confirmation, including after cancelling", async () => {
    setup();
    await using screen = await render(
      <>
        <ScheduledTasksSettings />
        <ConfirmDialogHost />
      </>,
    );
    await userEvent.click(
      screen.getByRole("button", { name: "Actions for Review issues · Laptop" }),
    );
    await userEvent.click(page.getByRole("menuitem", { name: "Delete", exact: true }));
    await expect.element(page.getByRole("alertdialog")).toBeVisible();
    expect(state.remove).not.toHaveBeenCalled();
    await userEvent.click(page.getByRole("button", { name: "Cancel", exact: true }));
    expect(state.remove).not.toHaveBeenCalled();
    await expect
      .element(screen.getByRole("button", { name: "Actions for Review issues · Laptop" }))
      .toBeVisible();
    await userEvent.click(
      screen.getByRole("button", { name: "Actions for Review issues · Laptop" }),
    );
    await userEvent.click(page.getByRole("menuitem", { name: "Delete", exact: true }));
    await userEvent.click(page.getByRole("button", { name: "Confirm", exact: true }));
    await vi.waitFor(() =>
      expect(state.remove).toHaveBeenCalledExactlyOnceWith(expect.anything(), {
        environmentId,
        input: { id: task.id },
      }),
    );
  });

  it("keeps model options when the same model is reselected on a new task", async () => {
    const selection = setupEffortTask();
    await using screen = await render(<ScheduledTasksSettings />);
    await screen.getByRole("button", { name: "New task" }).click();
    await page.getByRole("combobox", { name: "Workspace" }).click();
    await page.getByRole("option", { name: "Use the project checkout" }).click();
    await fillTitleAndPrompt();
    await page.getByRole("button", { name: "Model: GPT-5.4", exact: true }).click();
    await page.getByRole("option", { name: /GPT-5.4/ }).click();
    await expect.element(page.getByRole("button", { name: "High", exact: true })).toBeVisible();
    await page.getByRole("button", { name: "Create task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert).toHaveBeenLastCalledWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({ modelSelection: selection }),
      }),
    );
  });

  it("saves a changed effort and drops options when switching models", async () => {
    const selection = setupEffortTask();
    await using screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    await fillTitleAndPrompt();
    await page.getByRole("button", { name: "High", exact: true }).click();
    await page.getByRole("menuitemradio", { name: /^Low/ }).click();
    await expect.element(page.getByRole("button", { name: "Low", exact: true })).toBeVisible();
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert).toHaveBeenLastCalledWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({
          modelSelection: {
            ...selection,
            options: expect.arrayContaining([{ id: "reasoningEffort", value: "low" }]),
          },
        }),
      }),
    );

    await screen.rerender(<ScheduledTasksSettings />);
    await screen.rerender(<ScheduledTasksSettings taskId={task.id} />);
    await page.getByRole("button", { name: "Model: GPT-5.4", exact: true }).click();
    await page.getByRole("option", { name: /Plain model/ }).click();
    expect(page.getByRole("button", { name: "High", exact: true }).query()).toBeNull();
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert).toHaveBeenLastCalledWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({
          modelSelection: { instanceId: selection.instanceId, model: "plain" },
        }),
      }),
    );
  });

  it.each([
    { runs: "in new threads", threadId: null, hidden: "gpt-5.4", name: "Model: GPT-5.4" },
    {
      runs: "in one thread",
      threadId: task.threadId,
      hidden: "gpt-5.5",
      name: "Model: Bound model",
    },
  ])("names the hidden model of a task that runs $runs", async ({ threadId, hidden, name }) => {
    const selection = setupEffortTask();
    state.tasks = [{ ...task, threadId, modelSelection: selection }];
    state.settings = {
      ...state.settings,
      providerModelPreferences: {
        [selection.instanceId]: { hiddenModels: [hidden], modelOrder: [] },
      },
    };
    await using _screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    await expect.element(page.getByRole("button", { name: "Save task" })).toBeVisible();
    await expect
      .element(page.getByRole("button", { name, exact: true }), { timeout: 3_000 })
      .toBeVisible();
  });

  it("keeps changes another client saved while the form was open", async () => {
    setupEffortTask();
    await using screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    await userEvent.fill(page.getByRole("textbox", { name: "Name" }), "New title");
    const live = { ...state.tasks[0]!, prompt: "Prompt from another client", enabled: false };
    state.tasks = [live];
    await screen.rerender(
      <ScheduledTasksSettings environmentId={environmentId} taskId={task.id} />,
    );
    // Any task's run sends the whole list again.
    state.tasks = [{ ...live }];
    await screen.rerender(<ScheduledTasksSettings taskId={task.id} />);
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledOnce());
    // Fields left out of the request keep their stored value.
    expect({ ...live, ...state.upsert.mock.lastCall?.[1].input }).toMatchObject({
      title: "New title",
      prompt: live.prompt,
      enabled: false,
    });
  });

  it("saves a shell command that returns to the one the form opened with", async () => {
    setup();
    const withCommand = (command: string): ScheduledTask => ({
      ...task,
      threadId: null,
      purposeIntent: { version: 1, intent: { type: "unscoped" } },
      command: { command, run: null, failureStreak: 0, lastSuccessfulRunId: null },
    });
    state.tasks = [withCommand("sweep")];
    state.upsert.mockReturnValue(Effect.succeed({ task: withCommand("sweep") }));
    await using _screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    const command = page.getByRole("textbox", { name: "Shell command" });
    await expect.element(command).toHaveValue("sweep");
    state.tasks = [withCommand("sweep --all")];
    await expect.element(command).toHaveValue("sweep --all");
    await userEvent.fill(command, "sweep");
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert.mock.lastCall?.[1].input).toMatchObject({ shellCommand: "sweep" }),
    );
  });

  it("saves a task another client moved out of the project Settings shows", async () => {
    setupEffortTask();
    state.projectScoped = true;
    await using screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    await expect.element(page.getByLabelText("Project", { exact: true })).toBeVisible();
    state.tasks = [{ ...state.tasks[0]!, projectId: otherProjectId }];
    await screen.rerender(<ScheduledTasksSettings taskId={task.id} />);
    await userEvent.fill(page.getByRole("textbox", { name: "Name" }), "New title");
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert).toHaveBeenLastCalledWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({ title: "New title", projectId: otherProjectId }),
      }),
    );
  });

  it("follows a schedule type another client saved after a look at Once", async () => {
    setupEffortTask();
    const daily = {
      ...state.tasks[0]!,
      schedule: { type: "fixed_time", timeOfDay: "09:00" },
    } as const;
    state.tasks = [daily];
    await using _screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    await page.getByRole("button", { name: "Once", exact: true }).click();
    await page.getByRole("button", { name: "At a time", exact: true }).click();
    const schedule = { type: "interval", everyMs: 7_200_000 } as const;
    await act(() => {
      state.tasks = [{ ...daily, schedule }];
    });
    await userEvent.fill(page.getByRole("textbox", { name: "Name" }), "New title");
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledOnce());
    expect(state.upsert.mock.lastCall?.[1].input).toMatchObject({ title: "New title", schedule });
  });

  it("keeps the opening name typed again after another client renamed the task", async () => {
    setupEffortTask();
    const opened = { ...state.tasks[0]!, title: "Daily summary" };
    state.tasks = [opened];
    await using _screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    const name = page.getByRole("textbox", { name: "Name" });
    await userEvent.fill(name, "Team summary");
    const live = { ...opened, title: "Morning report" };
    await act(() => {
      state.tasks = [live];
    });
    await userEvent.fill(name, "Daily summary");
    // Any task's run sends the whole list again.
    await act(() => {
      state.tasks = [{ ...live }];
    });
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledOnce());
    expect(state.upsert.mock.lastCall?.[1].input).toMatchObject({ title: "Daily summary" });
  });

  it("shows loading instead of disconnected while a machine's config is pending", async () => {
    setup();
    state.connected = false;
    await using screen = await render(<ScheduledTasksSettings />);
    for (const phase of ["connecting", "connected"] as const) {
      state.pendingPhase = phase;
      await screen.rerender(<ScheduledTasksSettings key={phase} />);
      await expect
        .element(screen.getByRole("status", { name: "Loading scheduled tasks…" }))
        .toBeVisible();
      await expect.element(screen.getByText("Environment disconnected")).not.toBeInTheDocument();
    }
    state.secondary = true;
    await screen.rerender(<ScheduledTasksSettings key="multi" />);
    await expect.element(screen.getByText(/Not connected/)).not.toBeInTheDocument();
    state.pendingPhase = null;
    await screen.rerender(<ScheduledTasksSettings key="disconnected" />);
    await expect.element(screen.getByText(/Not connected: Laptop/)).toBeVisible();
  });

  it("creates on a permitted secondary and reacts to permission changes", async () => {
    setup();
    state.secondary = true;
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };
    registry.set(permissions.get(environmentId)!, false);
    await using screen = await render(
      <RegistryContext.Provider value={registry}>
        <ScheduledTasksSettings />
      </RegistryContext.Provider>,
    );
    const create = screen.getByRole("button", { name: "New task" });
    await expect.element(create).toBeEnabled();
    await act(() => registry.set(permissions.get(secondaryId)!, false));
    await expect.element(create).toBeDisabled();
    await act(() => registry.set(permissions.get(secondaryId)!, true));
    await expect.element(create).toBeEnabled();
    await create.click();
    await expect.element(page.getByLabelText("Runs on")).toHaveTextContent("Secondary");
  });

  it("does not open a linked task from a failed subscription's stale list", async () => {
    setup();
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };
    registry.set(tasksFailed, true);
    await using screen = await render(
      <RegistryContext.Provider value={registry}>
        <ScheduledTasksSettings taskId={task.id} />
      </RegistryContext.Provider>,
    );
    await expect.element(screen.getByText("Review issues", { exact: true })).toBeVisible();
    await expect.element(page.getByRole("dialog")).not.toBeInTheDocument();
  });

  it("opens a command task as its command and saves only an edited command", async () => {
    setup();
    const commandTask: ScheduledTask = {
      ...task,
      threadId: null,
      purposeIntent: { version: 1, intent: { type: "unscoped" } },
      command: {
        command: "/usr/local/bin/sweep",
        run: null,
        failureStreak: 0,
        lastSuccessfulRunId: null,
      },
    };
    state.tasks = [commandTask];
    state.upsert.mockReturnValue(
      Effect.succeed({
        task: { ...commandTask, command: { ...commandTask.command!, command: "sweep --all" } },
      }),
    );
    await using _screen = await render(<ScheduledTasksSettings taskId={task.id} />);
    const dialog = page.getByRole("dialog");
    const command = dialog.getByRole("textbox", { name: "Shell command" });
    await expect.element(command).toHaveValue("/usr/local/bin/sweep");
    expect(dialog.getByRole("textbox", { name: "Prompt", exact: true }).query()).toBeNull();
    expect(dialog.getByText("Model", { exact: true }).query()).toBeNull();
    expect(dialog.getByText("Destination", { exact: true }).query()).toBeNull();

    await dialog.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledTimes(1));
    const unchanged = state.upsert.mock.lastCall?.[1];
    expect(unchanged.input).not.toHaveProperty("shellCommand");
    expect(unchanged.input).toMatchObject({
      prompt: task.prompt,
      modelSelection: task.modelSelection,
    });

    await _screen.rerender(<ScheduledTasksSettings />);
    await _screen.rerender(<ScheduledTasksSettings taskId={task.id} />);
    await userEvent.fill(page.getByRole("textbox", { name: "Shell command" }), " sweep --all ");
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() =>
      expect(state.upsert).toHaveBeenLastCalledWith(expect.anything(), {
        environmentId,
        input: expect.objectContaining({ shellCommand: "sweep --all", prompt: task.prompt }),
      }),
    );
  });

  it("defaults a fresh task to Prism only where the server offers roles", async () => {
    setupEffortTask();
    state.prismRoles = true;
    const writerTask = { ...state.tasks[0]!, prismRole: { role: "writer" as const } };
    state.tasks = [writerTask];
    state.upsert.mockImplementation((_, { input }) =>
      Effect.succeed({ task: { ...writerTask, prismRole: input.prismRole ?? undefined } }),
    );
    const savedInput = () => state.upsert.mock.lastCall?.[1].input;
    // A fresh registry, so the list does not show another test's cached tasks.
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };
    const view = (taskId?: ScheduledTaskId) => (
      <RegistryContext.Provider value={registry}>
        <ScheduledTasksSettings {...(taskId ? { taskId } : {})} />
      </RegistryContext.Provider>
    );
    await using screen = await render(view());
    await expect.element(screen.getByText("Review issues", { exact: true })).toBeVisible();
    await expect.element(screen.getByText("Prism · Writer", { exact: true })).toBeVisible();

    await screen.getByRole("button", { name: "New task" }).click();
    await page.getByRole("combobox", { name: "Workspace" }).click();
    await page.getByRole("option", { name: "Use the project checkout" }).click();
    await fillTitleAndPrompt();
    await expect
      .element(page.getByRole("combobox", { name: "Prism role" }))
      .toHaveTextContent("Worker");
    await expect
      .element(page.getByRole("combobox", { name: "Worker lane" }))
      .toHaveTextContent("Medium");
    expect(page.getByRole("button", { name: "Model: GPT-5.4", exact: true }).query()).toBeNull();
    await page.getByRole("button", { name: "Fixed model" }).click();
    await expect
      .element(page.getByRole("button", { name: "Model: GPT-5.4", exact: true }))
      .toBeVisible();
    await page.getByRole("button", { name: "Create task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledTimes(1));
    expect(savedInput()).toMatchObject({ prismRole: null });

    await screen.rerender(view(task.id));
    await expect
      .element(page.getByRole("combobox", { name: "Prism role" }))
      .toHaveTextContent("Writer");
    expect(page.getByRole("combobox", { name: "Worker lane" }).query()).toBeNull();
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledTimes(2));
    expect(savedInput()).toMatchObject({ prismRole: { role: "writer" } });

    // An older server would drop the role, so the form neither shows nor sends one.
    state.prismRoles = false;
    await screen.rerender(view());
    await screen.rerender(view(task.id));
    await expect
      .element(page.getByRole("button", { name: "Model: GPT-5.4", exact: true }))
      .toBeVisible();
    expect(page.getByRole("combobox", { name: "Prism role" }).query()).toBeNull();
    await page.getByRole("button", { name: "Save task" }).click();
    await vi.waitFor(() => expect(state.upsert).toHaveBeenCalledTimes(3));
    expect(savedInput()).not.toHaveProperty("prismRole");
  });

  it("blocks saving while the task subscription is failed and keeps the draft", async () => {
    setup();
    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };
    await using _screen = await render(
      <RegistryContext.Provider value={registry}>
        <ScheduledTasksSettings taskId={task.id} />
      </RegistryContext.Provider>,
    );
    const dialog = page.getByRole("dialog");
    const name = dialog.getByRole("textbox", { name: "Name" });
    const save = dialog.getByRole("button", { name: "Save task" });
    await expect.element(name).toHaveValue("Review issues");
    await userEvent.fill(name, "Review stale issues");
    await expect.element(save).toBeEnabled();

    await act(() => registry.set(tasksFailed, true));
    await expect.element(dialog.getByText("Connection lost")).toBeVisible();
    await expect.element(save).toBeDisabled();
    await expect.element(name).toHaveValue("Review stale issues");

    await act(() => registry.set(tasksFailed, false));
    await expect.element(save).toBeEnabled();
  });
});
