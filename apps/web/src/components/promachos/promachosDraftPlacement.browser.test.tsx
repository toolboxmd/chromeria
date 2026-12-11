import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";

import { render } from "../../../test/render";
import { DraftId, useComposerDraftStore } from "../../composerDraftStore";
import { useSidebarDrafts } from "../sidebar/SidebarDraftBlock";

const NO_TERMINAL_LABELS: ReadonlyMap<string, string> = new Map();

function ListedDrafts(props: {
  scopedProjectKeys?: ReadonlySet<string>;
  hiddenProjectKeys?: ReadonlySet<string>;
}) {
  const { draftIds } = useSidebarDrafts(
    props.scopedProjectKeys ?? null,
    null,
    NO_TERMINAL_LABELS,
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
