import { threadKey } from "@t3tools/client-runtime/state/entities";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { IssueLinkedThread } from "@t3tools/contracts/issueLinks";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";
import { render } from "../../test/render";
import { openCommandPalette } from "../commandPaletteBus";
import { useCommandPaletteStore } from "../commandPaletteStore";
import { LAST_USED_PROJECT_STORAGE_KEY } from "../hooks/useHandleNewThread";
import { removeLocalStorageItem } from "../hooks/useLocalStorage";
import { makeThreadFixture } from "../test-fixtures";
import type { Project, Thread } from "../types";
import { CommandPalette } from "./CommandPaletteHost";
import { Sheet, SheetPopup } from "./ui/sheet";
import { filterCommandPaletteGroups } from "./CommandPalette.logic";

const entities = vi.hoisted(() => ({
  projects: [] as ReadonlyArray<Project>,
  threads: [] as ReadonlyArray<Thread>,
  activeThread: undefined as Thread | undefined,
  handleNewThread: vi.fn(async () => undefined),
  issueThreads: [] as ReadonlyArray<{
    environmentId: EnvironmentId;
    threads: ReadonlyArray<IssueLinkedThread>;
  }>,
  loadedRefs: [] as ReadonlyArray<ScopedThreadRef>,
  hiddenKeys: new Set<string>(),
  hiding: false,
  delegatedUnderParent: new Set<string>() as ReadonlySet<string>,
  preloadThreadPullRequestsPanel: vi.fn(),
}));
vi.mock("./CommandPalette.logic", { spy: true });
vi.mock("./chat/rightPanelSurfacePreload", async (original) => ({
  ...(await original<typeof import("./chat/rightPanelSurfacePreload")>()),
  preloadThreadPullRequestsPanel: entities.preloadThreadPullRequestsPanel,
}));
vi.mock("../state/server", async (original) => {
  const actual = await original<typeof import("../state/server")>();
  const { Atom } = await import("effect/reactivity");
  const { compileResolvedKeybindingsConfig } = await import("@t3tools/shared/keybindings");
  const { THREAD_JUMP_KEYBINDING_COMMANDS } = await import("@t3tools/contracts/keybindings");
  // The default jump bindings are desktop-only; these hold in the browser too.
  const jumpBindings = compileResolvedKeybindingsConfig(
    THREAD_JUMP_KEYBINDING_COMMANDS.map((command, index) => ({
      key: `mod+${index + 1}`,
      command,
    })),
  );
  return { ...actual, primaryServerKeybindingsAtom: Atom.make(jumpBindings) };
});
vi.mock("../hooks/useHandleNewThread", async (original) => {
  const actual = await original<typeof import("../hooks/useHandleNewThread")>();
  return {
    ...actual,
    useHandleNewThread: () => ({
      ...actual.useHandleNewThread(),
      activeThread: entities.activeThread,
      handleNewThread: entities.handleNewThread,
    }),
  };
});
vi.mock("../state/entities", async (original) => ({
  ...(await original<typeof import("../state/entities")>()),
  useProjects: () => entities.projects,
  usePaletteThreadShells: () => entities.threads,
  readVisibleThreadShells: () => entities.threads,
  useServerConfigs: () =>
    new Map([[EnvironmentId.make("local"), { environment: { capabilities: {} }, settings: {} }]]),
  useThreadRefs: () => entities.loadedRefs,
  useHiddenThreadKeys: () => entities.hiddenKeys,
  useAnyEnvironmentHiding: () => entities.hiding,
  useDelegatedUnderParent: () => entities.delegatedUnderParent,
}));

vi.mock("./issues/issuePaletteThreads", () => ({
  usePaletteIssueThreads: () => entities.issueThreads,
}));

function setup(state: Partial<typeof entities> = {}) {
  // Earlier browser test files share this origin's localStorage; a remembered project
  // that is not listed here hides the default "New thread in <project>" row.
  removeLocalStorageItem(LAST_USED_PROJECT_STORAGE_KEY);
  useCommandPaletteStore.setState(useCommandPaletteStore.getInitialState(), true);
  entities.projects = state.projects ?? [];
  entities.threads = state.threads ?? [];
  entities.activeThread = state.activeThread;
  entities.issueThreads = [];
  entities.loadedRefs = [];
  entities.hiddenKeys = new Set();
  entities.hiding = false;
  entities.delegatedUnderParent = state.delegatedUnderParent ?? new Set();
  entities.handleNewThread.mockClear();
  entities.preloadThreadPullRequestsPanel.mockClear();
}

function setupThreadWithLinkedPullRequest() {
  const thread = makeThreadFixture({
    environmentId: EnvironmentId.make("local"),
    pullRequests: [
      {
        host: "github.com",
        repository: "acme/app",
        number: 1,
        url: "https://github.com/acme/app/pull/1",
        source: "manual",
        linkedAt: "2026-03-01T00:00:00.000Z",
        snapshot: null,
        stack: null,
      },
    ],
  });
  setup({ threads: [thread], activeThread: thread });
}

function makeProject(title: string): Project {
  return {
    id: ProjectId.make(title),
    environmentId: EnvironmentId.make("local"),
    title,
    workspaceRoot: `/work/${title}`,
    repositoryIdentity: null,
    defaultModelSelection: null,
    createdAt: "2026-03-01T00:00:00.000Z",
    updatedAt: "2026-03-01T00:00:00.000Z",
    scripts: [],
  };
}

/** Newest first, so `alpha N` is the Nth search result. */
function makeSearchableThreads(count: number) {
  return Array.from({ length: count }, (_, index) =>
    makeThreadFixture({
      id: ThreadId.make(`alpha-${index}`),
      environmentId: EnvironmentId.make("local"),
      title: `alpha ${index}`,
      updatedAt: new Date(Date.UTC(2026, 2, 1, 0, count - index)).toISOString(),
    }),
  );
}

describe("CommandPalette open intents", () => {
  it("opens a searched project's latest listed thread, not a newer subagent, delegated task, or parked thread", async () => {
    const environmentId = EnvironmentId.make("local");
    const projectId = ProjectId.make("acme");
    const parentId = ThreadId.make("parent");
    const delegatedId = ThreadId.make("delegated");
    setup({
      // Fork: a delegated task the client lists under its parent opens from there.
      delegatedUnderParent: new Set([threadKey({ environmentId, threadId: delegatedId })]),
      projects: [
        {
          id: projectId,
          environmentId,
          title: "Acme",
          workspaceRoot: "/work/acme",
          repositoryIdentity: null,
          defaultModelSelection: null,
          createdAt: "2026-03-01T00:00:00.000Z",
          updatedAt: "2026-03-01T00:00:00.000Z",
          scripts: [],
        },
      ],
      threads: [
        makeThreadFixture({
          id: parentId,
          environmentId,
          projectId,
          latestUserMessageAt: "2026-03-02T00:00:00.000Z",
        }),
        makeThreadFixture({
          id: ThreadId.make("subagent"),
          environmentId,
          projectId,
          updatedAt: "2026-03-03T00:00:00.000Z",
          lineage: {
            rootThreadId: parentId,
            parentThreadId: parentId,
            relationshipToParent: "subagent",
          },
        }),
        makeThreadFixture({
          id: delegatedId,
          environmentId,
          projectId,
          latestUserMessageAt: "2026-03-04T00:00:00.000Z",
          delegatedFrom: {
            environmentId,
            threadId: parentId,
            title: "Parent",
          },
        }),
        makeThreadFixture({
          id: ThreadId.make("settled"),
          environmentId,
          projectId,
          latestUserMessageAt: "2026-03-05T00:00:00.000Z",
          settledOverride: "settled",
        }),
        makeThreadFixture({
          id: ThreadId.make("snoozed"),
          environmentId,
          projectId,
          latestUserMessageAt: "2026-03-06T00:00:00.000Z",
          snoozedUntil: "2999-01-01T00:00:00.000Z",
        }),
      ],
    });
    await using screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({ query: "Acme" });
    await page.getByRole("option", { name: /Acme/ }).first().click();

    await vi.waitFor(() => expect(screen.router?.state.location.pathname).toBe("/local/parent"));
  });

  it("numbers filtered New thread in... rows from 1 and jumps to them", async () => {
    using _platform = vi.spyOn(navigator, "platform", "get").mockReturnValue("Linux x86_64");
    setup({ projects: [makeProject("server"), makeProject("lima")] });
    await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({ open: "new-thread-in" });
    await userEvent.fill(page.getByPlaceholder("Search..."), "li");
    await expect.element(page.getByRole("option", { name: /server/ })).not.toBeInTheDocument();
    await expect.element(page.getByRole("option", { name: /lima/ })).toMatchTextContent("Ctrl1");
    await userEvent.keyboard("{Control>}1{/Control}");

    await vi.waitFor(() =>
      expect(entities.handleNewThread).toHaveBeenCalledWith({
        environmentId: EnvironmentId.make("local"),
        projectId: ProjectId.make("lima"),
      }),
    );
  });

  it("lets Shift+Home and Shift+End select text in the search input", async () => {
    setup({ projects: [makeProject("server"), makeProject("lima")] });
    await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({ query: "lima" });
    const input = page.getByRole("combobox");
    await expect.element(input).toHaveValue("lima");
    await expect.element(page.getByRole("option", { name: /lima/ }).first()).toBeVisible();
    const element = input.element() as HTMLInputElement;
    element.setSelectionRange(4, 4);

    await userEvent.keyboard("{Shift>}{Home}{/Shift}");
    expect([element.selectionStart, element.selectionEnd]).toEqual([0, 4]);

    element.setSelectionRange(0, 0);
    await userEvent.keyboard("{Shift>}{End}{/Shift}");
    expect([element.selectionStart, element.selectionEnd]).toEqual([0, 4]);
  });

  it("shows the environment label on scratch threads without a project", async () => {
    const environmentId = EnvironmentId.make("remote");
    setup({
      projects: [],
      threads: [
        makeThreadFixture({
          id: ThreadId.make("scratch-thread"),
          environmentId,
          projectId: ProjectId.make("missing-scratch-project"),
          title: "Scratchpad investigation",
          branch: null,
        }),
      ],
    });
    await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({ query: "Scratchpad" });

    const option = page.getByRole("option", { name: /Scratchpad investigation/ });
    await expect.element(option).toBeVisible();
    await expect.element(option.getByText("Remote")).toBeVisible();
  });

  it("preloads the linked items panel when hover after typing highlights its row", async () => {
    setupThreadWithLinkedPullRequest();
    await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({});
    await userEvent.fill(page.getByRole("combobox"), "linked");
    const option = page.getByRole("option", { name: /Show linked items/ });
    await option.hover();

    await expect.element(option).toHaveAttribute("data-highlighted");
    expect(entities.preloadThreadPullRequestsPanel).toHaveBeenCalled();
  });

  it("highlights the first row after typing, and one ArrowDown reaches and preloads the second", async () => {
    setupThreadWithLinkedPullRequest();
    await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

    openCommandPalette({});
    await userEvent.fill(page.getByRole("combobox"), "stack");
    const rows = page.getByRole("option");
    await expect.element(rows.nth(1)).toMatchTextContent("Show linked items");
    await expect.element(rows.first()).toHaveAttribute("data-active");
    expect(entities.preloadThreadPullRequestsPanel).not.toHaveBeenCalled();
    await userEvent.keyboard("{ArrowDown}");

    await expect.element(rows.nth(1)).toHaveAttribute("data-active");
    await expect.element(rows.first()).not.toHaveAttribute("data-active");
    expect(entities.preloadThreadPullRequestsPanel).toHaveBeenCalled();
  });

  it("moves the highlight without filtering again, and Enter opens the row it reached", async () => {
    setup({ threads: makeSearchableThreads(20) });
    await using screen = await render(<CommandPalette>{null}</CommandPalette>);

    // Typing would leave a debounced message search to land among the moves.
    openCommandPalette({ query: "alpha" });
    const rows = page.getByRole("option", { name: /alpha/ });
    // The first move also records that the user reached the results.
    await rows.nth(1).hover();
    await expect.element(rows.nth(1)).toHaveAttribute("data-active");

    const filterPasses = vi.mocked(filterCommandPaletteGroups);
    filterPasses.mockClear();
    await rows.nth(2).hover();
    await expect.element(rows.nth(2)).toHaveAttribute("data-active");
    await userEvent.keyboard("{ArrowDown>15/}");

    const active = page.getByRole("option", { name: /alpha 17/ });
    await expect.element(active).toHaveAttribute("data-active");
    await expect.element(active).toBeInViewport();
    expect(document.querySelectorAll('[role="option"][data-active]')).toHaveLength(1);
    expect(filterPasses.mock.calls.length, "redundant palette filter passes").toBe(0);

    await userEvent.keyboard("{Enter}");
    await vi.waitFor(() => expect(screen.router?.state.location.pathname).toBe("/local/alpha-17"));
  });

  it("keeps app-shell Sheets nested without a backdrop", async () => {
    setup();
    await using _screen = await render(
      <CommandPalette>
        <Sheet open>
          <SheetPopup showCloseButton={false}>Sheet body</SheetPopup>
        </Sheet>
      </CommandPalette>,
    );

    await expect.element(page.getByRole("dialog")).toBeVisible();
    expect(document.querySelectorAll('[data-slot="sheet-backdrop"]')).toHaveLength(0);
  });

  it.each([
    { name: "opens the typed thread", text: "alpha 7", opens: "/local/alpha-7" },
    {
      name: "keeps a mouse choice that still matches",
      settled: "alpha",
      text: "alpha 1",
      hover: /alpha 12/,
      opens: "/local/alpha-12",
    },
  ])("Enter before the rows follow the text $name", async (row) => {
    const { settled = "", text, hover, opens } = row;
    setup({ projects: [makeProject("server")], threads: makeSearchableThreads(20) });
    await using screen = await render(<CommandPalette>{null}</CommandPalette>);
    openCommandPalette({ query: settled });
    const oldRow = page.getByRole("option", { name: hover ?? /New thread in server/ });
    await expect.element(oldRow).toBeVisible();
    const oldRowElement = oldRow.element();

    // One task: the browser gets no chance to render the deferred rows between the events.
    const input = page.getByRole("combobox").element() as HTMLInputElement;
    const setValue = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!;
    setValue.call(input, text);
    input.dispatchEvent(new InputEvent("input", { bubbles: true }));
    if (hover) oldRowElement.dispatchEvent(new MouseEvent("mousemove", { bubbles: true }));
    input.dispatchEvent(
      new KeyboardEvent("keydown", { key: "Enter", bubbles: true, cancelable: true }),
    );

    await expect.element(oldRow).not.toBeInTheDocument();
    expect(entities.handleNewThread).not.toHaveBeenCalled();
    await vi.waitFor(() => expect(screen.router?.state.location.pathname).toBe(opens));
  });

  it.each([
    ["MacIntel", "Meta"],
    ["Linux x86_64", "Control"],
  ])(
    "%s copy prefers selected search text over the highlighted thread",
    async (platform, modifier) => {
      using _platform = vi.spyOn(navigator, "platform", "get").mockReturnValue(platform);
      // Its linked PR must not replace the thread the user picked.
      setupThreadWithLinkedPullRequest();
      const others = makeSearchableThreads(2);
      const picked = { ...entities.threads[0]!, title: "alpha linked" };
      entities.threads = [...others, picked];
      entities.activeThread = others[0];
      using write = vi.spyOn(navigator.clipboard, "write").mockResolvedValue();
      await using _screen = await render(<CommandPalette>{null}</CommandPalette>);

      openCommandPalette({ query: "alpha" });
      const linked = page.getByRole("option", { name: /alpha linked/ });
      await linked.hover();
      await expect.element(linked).toHaveAttribute("data-active");
      await expect.element(page.getByText("Copy thread", { exact: true })).toBeVisible();
      const input = page.getByRole("combobox").element() as HTMLInputElement;

      input.setSelectionRange(1, 1);
      await userEvent.keyboard("{Shift>}{ArrowRight>3/}{/Shift}");
      await expect.element(page.getByText("Copy thread", { exact: true })).not.toBeInTheDocument();
      const copy = new KeyboardEvent("keydown", {
        key: "c",
        metaKey: modifier === "Meta",
        ctrlKey: modifier === "Control",
        bubbles: true,
        cancelable: true,
      });
      expect(input.dispatchEvent(copy)).toBe(true);
      expect(window.getSelection()?.toString()).toBe("lph");
      expect(write).not.toHaveBeenCalled();
      expect(useCommandPaletteStore.getState().open).toBe(true);

      await userEvent.keyboard("{ArrowRight}");
      await expect.element(page.getByText("Copy thread", { exact: true })).toBeVisible();
      await userEvent.keyboard(`{${modifier}>}c{/${modifier}}`);
      await vi.waitFor(() => expect(write).toHaveBeenCalledOnce());
      const copied = await write.mock.calls[0]![0][0]!.getType("text/plain");
      expect(await copied.text()).toContain(`/local/${picked.id}`);
      expect(useCommandPaletteStore.getState().open).toBe(false);
    },
  );
});

describe.each(["owner/repo#29", "https://github.com/owner/repo/issues/29", "#29"])(
  "Issue-linked thread search for %s",
  (query) => {
    it.each([true, false])(
      "keeps environment-qualified visibility when hiding is %s",
      async (hiding) => {
        setup();
        const local = EnvironmentId.make("local");
        const remote = EnvironmentId.make("remote");
        const sharedId = ThreadId.make("shared");
        const visibleId = ThreadId.make("visible");
        const unloadedId = ThreadId.make("unloaded");
        const elsewhereId = ThreadId.make("elsewhere");
        const linkedThread = (id: ThreadId, title: string): IssueLinkedThread => ({
          id,
          projectId: ProjectId.make("project"),
          title,
          archivedAt: null,
          sources: [],
          pullRequests: [],
        });
        entities.hiding = hiding;
        entities.hiddenKeys = new Set(hiding ? ["local\u0000shared"] : []);
        entities.loadedRefs = [
          { environmentId: local, threadId: sharedId },
          { environmentId: local, threadId: visibleId },
          { environmentId: remote, threadId: sharedId },
          { environmentId: remote, threadId: elsewhereId },
        ];
        entities.issueThreads = [
          {
            environmentId: local,
            threads: [
              linkedThread(sharedId, "Private local linked thread"),
              linkedThread(visibleId, "Visible local linked thread"),
              linkedThread(unloadedId, "Unloaded local linked thread"),
              linkedThread(elsewhereId, "Loaded only elsewhere local link"),
            ],
          },
          {
            environmentId: remote,
            threads: [
              linkedThread(sharedId, "Visible remote shared thread"),
              linkedThread(elsewhereId, "Visible remote loaded elsewhere"),
            ],
          },
        ];
        await using screen = await render(<CommandPalette>{null}</CommandPalette>);
        openCommandPalette({ query });
        await expect
          .element(page.getByRole("option", { name: /Visible local linked thread/ }))
          .toBeVisible();
        await expect
          .element(page.getByRole("option", { name: /Visible remote shared thread/ }))
          .toBeVisible();
        await expect
          .element(page.getByRole("option", { name: /Visible remote loaded elsewhere/ }))
          .toBeVisible();
        for (const title of [
          "Private local linked thread",
          "Unloaded local linked thread",
          "Loaded only elsewhere local link",
        ]) {
          const row = page.getByRole("option", { name: new RegExp(title) });
          if (hiding) await expect.element(row).not.toBeInTheDocument();
          else await expect.element(row).toBeVisible();
        }
        await page.getByRole("option", { name: /Visible remote shared thread/ }).click();
        await vi.waitFor(() =>
          expect(screen.router?.state.location.pathname).toBe("/remote/shared"),
        );
      },
    );
  },
);
