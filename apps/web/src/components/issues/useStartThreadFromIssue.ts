import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { IssueKey } from "@t3tools/contracts/issueLinks";

import { useComposerDraftStore } from "~/composerDraftStore";
import { useEnvironments } from "~/state/environments";
import { useNewThreadHandler } from "~/hooks/useHandleNewThread";
import { useProjects } from "~/state/entities";
import { issueLinkEnvironment } from "~/state/issueLinks";
import { useAtomCommand } from "~/state/use-atom-command";
import {
  indexIssueProjects,
  resolveIndexedIssueProject,
  type StartableIssue,
  startThreadFromIssue,
} from "./issueLinks.logic";
import { environmentIdsWithCapability } from "./issueList.logic";

/**
 * "Start thread" on an Issue: a new thread in the project checked out from the Issue's
 * repository, in that project's usual worktree mode, linked at once, with the Issue waiting in
 * the composer for the user to send. `resolve` says which project, or why none.
 */
export function useStartThreadFromIssue() {
  const projects = useProjects();
  const newThread = useNewThreadHandler();
  const link = useAtomCommand(issueLinkEnvironment.link, { reportFailure: true });
  const { environments } = useEnvironments();
  // A project on a server that keeps Issue links, when there is one, so the thread links at once.
  const keepsLinks = new Set(environmentIdsWithCapability(environments, "issueLinks"));
  const preferred = (project: { readonly environmentId: EnvironmentId }) =>
    keepsLinks.has(project.environmentId);
  const indexedProjects = indexIssueProjects(projects, preferred);

  const resolve = (issue: IssueKey) => resolveIndexedIssueProject(indexedProjects, issue);

  const start = (issue: StartableIssue) =>
    startThreadFromIssue(issue, {
      projects,
      preferred,
      openDraft: (project) => newThread(scopeProjectRef(project.environmentId, project.id)),
      writePrompt: (draftId, prompt) => useComposerDraftStore.getState().setPrompt(draftId, prompt),
      link: (project, threadId, url) =>
        link({
          environmentId: project.environmentId,
          input: { threadId, target: { url }, source: "started" },
        }),
    });

  return { resolve, start };
}
