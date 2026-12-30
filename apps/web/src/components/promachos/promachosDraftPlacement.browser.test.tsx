import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "vite-plus/test";

import { render } from "../../../test/render";
import { DraftId, useComposerDraftStore } from "../../composerDraftStore";
import { appendPendingKeys, clearPendingKeysWhere, usePendingKeys } from "../chat/pendingKeys";
import { useSidebarDrafts } from "../sidebar/SidebarDraftBlock";
import { pickCodeLanding } from "./promachosMode";
import { PromachosDraftRows } from "./PromachosDrafts";

const NO_TERMINAL_LABELS: ReadonlyMap<string, string> = new Map();

function ListedDrafts(props: {
  scopedProjectKeys?: ReadonlySet<string>;
  hiddenProjectKeys?: ReadonlySet<string>;
}) {
  const { draftIds } = useSidebarDrafts(
    props.scopedProjectKeys ?? null,
    null,
    NO_TERMINAL_LABELS,
    undefined,
    props.hiddenProjectKeys,
  );
  return <output aria-label="drafts">[{draftIds.join(",")}]</output>;
}

it("lists a Promachos home draft in the home's list and leaves it out of the Code list", async () => {
  const initial = useComposerDraftStore.getState();
  using _store = {
    [Symbol.dispose]: () => useComposerDraftStore.setState(initial, true),
  };
  useComposerDraftStore.setState({
    draftsByThreadKey: {},
    draftThreadsByThreadKey: {},
    logicalProjectDraftThreadKeyByLogicalProjectKey: {},
  });
  const environmentId = EnvironmentId.make("draft-home-environment");
  const homeDraftId = DraftId.make("home-draft");
  initial.setProjectDraftThreadId(
    scopeProjectRef(environmentId, ProjectId.make("home-project")),
    homeDraftId,
    { threadId: ThreadId.make("home-thread") },
  );
  initial.setPrompt(homeDraftId, "Ask him about the trip");
  const codeDraftId = DraftId.make("code-draft");
  initial.setProjectDraftThreadId(
    scopeProjectRef(environmentId, ProjectId.make("code-project")),
    codeDraftId,
    { threadId: ThreadId.make("code-thread") },
  );
  initial.setPrompt(codeDraftId, "Fix the build");
  const homeKeys = new Set([`${environmentId}:home-project`]);

  // The Code list hides the home's drafts; the Promachos list is scoped to the home.
  await using screen = await render(<ListedDrafts hiddenProjectKeys={homeKeys} />);
  const drafts = screen.getByLabelText("drafts");
  await expect.element(drafts).toHaveTextContent("[code-draft]");
  await screen.rerender(<ListedDrafts scopedProjectKeys={homeKeys} />);
  await expect.element(drafts).toHaveTextContent("[home-draft]");
});

function PasteKey(props: { draftId: DraftId }) {
  const [, update] = usePendingKeys(props.draftId, props.draftId);
  const paste = () =>
    update((keys) => appendPendingKeys(keys, [{ name: "KEY", value: "sk-test", text: "sk-test" }]));
  return (
    <button type="button" onClick={paste}>
      Paste key
    </button>
  );
}

it("previews a home draft holding only a pasted key as the key, like the Code list", async () => {
  const initial = useComposerDraftStore.getState();
  using _store = {
    [Symbol.dispose]: () => {
      useComposerDraftStore.setState(initial, true);
      clearPendingKeysWhere(() => true);
    },
  };
  const draftId = DraftId.make("key-draft");
  initial.setProjectDraftThreadId(
    scopeProjectRef(EnvironmentId.make("key-environment"), ProjectId.make("home-project")),
    draftId,
    { threadId: ThreadId.make("key-thread") },
  );

  await using screen = await render(
    <ul>
      <PasteKey draftId={draftId} />
      <PromachosDraftRows
        draftIds={[draftId]}
        routeDraftId={null}
        routeDraftComposer={null}
        terminalLabels={NO_TERMINAL_LABELS}
        onOpen={() => {}}
      />
    </ul>,
  );
  await screen.getByRole("button", { name: "Paste key" }).click();
  await expect.element(screen.getByRole("link", { name: "API key, unsent draft" })).toBeVisible();
});

it("opens Code outside the home in the most recent available project", () => {
  const local = EnvironmentId.make("local");
  const remote = EnvironmentId.make("remote");
  const project = (title: string, day: number, environmentId = local) => ({
    id: ProjectId.make(title),
    title,
    environmentId,
    workspaceRoot: "/" + title,
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-01-01T00:00:00Z",
    updatedAt: `2026-01-0${day}T00:00:00Z`,
  });
  const home = project("home", 5);
  const archived = { ...project("archived", 4), archivedAt: home.updatedAt };
  const offline = project("offline", 3, remote);
  const recent = project("recent", 2);
  const refs = [scopeProjectRef(local, home.id)];
  const input = {
    projects: [home, archived, offline, project("old", 1), recent],
    threads: [],
    primary: null,
    connectedEnvironmentIds: [local],
  };
  expect(pickCodeLanding(input, refs)).toBe(recent);
  expect(pickCodeLanding({ ...input, projects: [home, archived, offline] }, refs)).toBe(home);
  expect(pickCodeLanding({ ...input, connectedEnvironmentIds: [] }, refs)).toBe(offline);
  expect(pickCodeLanding({ ...input, projects: [archived] }, refs)).toBeNull();
  expect(pickCodeLanding({ ...input, projects: [home] }, refs)).toBe(home);
  expect(pickCodeLanding({ ...input, projects: [home], connectedEnvironmentIds: [] }, refs)).toBe(
    home,
  );
});
