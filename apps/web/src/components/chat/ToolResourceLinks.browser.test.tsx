import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { resourcesFromToolItem } from "@t3tools/shared/toolOutput";
import { expect, it, vi } from "vite-plus/test";

import { render } from "../../../test/render";
import { AppAtomRegistryProvider, appAtomRegistry } from "../../rpc/atomRegistry";
import { reconcilePreviewServerSessions, resetPreviewStateForTests } from "../../previewStateStore";

// Only the list query is faked; refreshes go through the real atom runtime and count its runs.
const lists = vi.hoisted(() => ({ runs: 0 }));
vi.mock("../../state/preview", async () => {
  const { Atom: A } = await import("effect/reactivity");
  const listAtom = A.make(() => ++lists.runs).pipe(A.keepAlive);
  return { previewEnvironment: { list: () => listAtom } };
});

import { previewEnvironment } from "../../state/preview";
import { ToolResourceLinks } from "./ToolResourceLinks";

const owner = { environmentId: EnvironmentId.make("env-b"), threadId: ThreadId.make("b") };
const caller = { environmentId: EnvironmentId.make("env-a"), threadId: ThreadId.make("a") };

const tab = (name: string, epoch: string) =>
  resourcesFromToolItem({
    status: "completed",
    output: {
      resource: { type: "preview", ...owner, tabId: `${name}_${epoch}`, serverEpoch: epoch },
    },
  });

const rows = (
  thread: typeof owner,
  ...tabs: ReadonlyArray<ReturnType<typeof tab>>
): React.ReactElement => (
  <AppAtomRegistryProvider>
    {tabs.map((resources) => (
      <ToolResourceLinks key={JSON.stringify(resources)} resources={resources} threadRef={thread} />
    ))}
  </AppAtomRegistryProvider>
);

const ownerList = previewEnvironment.list({
  environmentId: owner.environmentId,
  input: { threadId: owner.threadId },
});

const list = (serverEpoch: string) =>
  reconcilePreviewServerSessions(owner, { sessions: [], serverEpoch, revision: 1 });

it("hides View browser only when its owner's list, received after the tab, names another run", async () => {
  resetPreviewStateForTests();
  using _list = { [Symbol.dispose]: appAtomRegistry.mount(ownerList) };
  const buttons = () => screen.getByRole("button", { name: "View browser" });
  // Cold launch: history shows a run-1 tab before any list, so it stays until one arrives.
  await using screen = await render(rows(owner, tab("tab_cold", "epoch-1")));
  await expect.element(buttons()).toBeVisible();
  // The first list is from run 2 but may predate the tab: it stays and asks for one more.
  const cold = lists.runs;
  list("epoch-2");
  await vi.waitFor(() => expect(lists.runs).toBe(cold + 1));
  await expect.element(buttons()).toBeVisible();
  // The next list, received after the tab was read, still names run 2: the tab's run ended.
  list("epoch-2");
  await expect.element(buttons()).not.toBeInTheDocument();

  // Two live run-3 tabs arrive while the client still holds that run-2 list: both stay shown and
  // share one list refresh, whatever times the tool reported.
  const before = lists.runs;
  await screen.rerender(rows(owner, tab("tab_live_1", "epoch-3"), tab("tab_live_2", "epoch-3")));
  await expect.element(buttons().nth(1)).toBeVisible();
  await vi.waitFor(() => expect(lists.runs).toBe(before + 1));
  // The newer list names run 3, and nothing asks again.
  list("epoch-3");
  await expect.element(buttons().nth(1)).toBeVisible();
  expect(lists.runs).toBe(before + 1);
});

it("never judges a linked tab outside its owning thread", async () => {
  resetPreviewStateForTests();
  using _list = { [Symbol.dispose]: appAtomRegistry.mount(ownerList) };
  const before = lists.runs;
  // The caller thread has a later list from its own run; the owner's tab is shown there as is.
  reconcilePreviewServerSessions(caller, {
    sessions: [],
    serverEpoch: "epoch-caller",
    revision: 1,
  });
  await using screen = await render(rows(caller, tab("tab_linked", "epoch-new")));
  await expect.element(screen.getByRole("button", { name: "View browser" })).toBeVisible();
  expect(lists.runs).toBe(before);
});

it("does not fetch a tab list that no preview sync keeps live", async () => {
  resetPreviewStateForTests();
  const before = lists.runs;
  // An embedded chat has no preview sync, so the owner's list is not mounted.
  list("epoch-2");
  await using screen = await render(rows(owner, tab("tab_unsynced", "epoch-3")));
  await expect.element(screen.getByRole("button", { name: "View browser" })).toBeVisible();
  expect(lists.runs).toBe(before);
});

it("keeps a tab's first read when a row is replaced in the same commit", async () => {
  resetPreviewStateForTests();
  using _list = { [Symbol.dispose]: appAtomRegistry.mount(ownerList) };
  const [old] = tab("tab_replaced", "epoch-1");
  const view = (key: string) => (
    <AppAtomRegistryProvider>
      <ToolResourceLinks key={key} resources={[old!]} threadRef={owner} />
    </AppAtomRegistryProvider>
  );
  const button = () => screen.getByRole("button", { name: "View browser" });
  // The cached list (from run 2) predates the tab's first read: one refresh.
  list("epoch-2");
  const before = lists.runs;
  await using screen = await render(view("a"));
  await expect.element(button()).toBeVisible();
  await screen.rerender(view("b"));
  await vi.waitFor(() => expect(lists.runs).toBe(before + 1));
  // The next list arrived after the first read: the tab's run ended, and nothing asks again.
  list("epoch-2");
  await expect.element(button()).not.toBeInTheDocument();
  expect(lists.runs).toBe(before + 1);
});
