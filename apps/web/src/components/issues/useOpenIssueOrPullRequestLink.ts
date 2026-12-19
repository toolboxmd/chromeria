import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { parseIssueUrl } from "@t3tools/contracts/issueLinks";
import { useNavigate } from "@tanstack/react-router";
import { type M, msg, useMessages } from "gt-react";
import { useRef } from "react";

import {
  canOpenLinksInApp,
  resolveBrowserLinkTargetPreference,
  resolveLinkTarget,
} from "~/browser/browserLinkTarget";
import { useRightPanelStore } from "~/rightPanelStore";
import { issueDetail } from "~/state/githubIssues";
import { useProjects, useServerConfigs } from "~/state/entities";
import { pullRequestEnvironment } from "~/state/pullRequests";
import { useAtomQueryRunner } from "~/state/use-atom-query-runner";
import { readPullRequestListPreferences } from "../pullRequest/pullRequestListPreferences";
import { stackedThreadToast, toastManager } from "../ui/toast";
import {
  browserMayBlockNewTab,
  issueLinkCandidate,
  openIssueOrPullRequestLink,
} from "./issueLinkOpening.logic";

const NO_MODIFIER = {
  metaKey: false,
  ctrlKey: false,
  preventDefault: () => undefined,
  stopPropagation: () => undefined,
};

function reportFailure(error: unknown, m: M) {
  console.error("[issue-link] failed to open link", error);
  toastManager.add(
    stackedThreadToast({
      type: "error",
      title: m(msg("Unable to open link")),
      description: error instanceof Error ? error.message : m(msg("An error occurred.")),
    }),
  );
}

/** Opens the Issues page with an Issue's side panel, read through the given server. */
function useOpenIssueInIssuesView() {
  const navigate = useNavigate();
  return (url: string, environmentId: EnvironmentId) =>
    void navigate({
      to: "/pull-requests",
      search: {
        ...readPullRequestListPreferences(),
        view: "issues",
        issue: url,
        selectedEnvironmentId: environmentId,
      },
    });
}

/**
 * Opens a GitHub `/issues/N` link in the app: the pull request panel for a pull request, the right
 * panel (or Issues page) for an Issue, else the browser. Null, doing nothing, for other links or
 * when the server reads no Issues. Both reads happen on click, never on render.
 */
export function useOpenIssueOrPullRequestLink(
  openChangeRequestLink: (
    event: typeof NO_MODIFIER,
    url: string,
    threadRef: undefined,
    environmentId: EnvironmentId | undefined,
  ) => boolean,
  openLink: (url: string) => Promise<void>,
  /** The thread the link is read in: Issues open beside it, and so can the in-app browser. */
  threadRef: ScopedThreadRef | undefined,
) {
  const m = useMessages();
  const projects = useProjects();
  const serverConfigs = useServerConfigs();
  const openIssue = useOpenIssueInIssuesView();
  const readPullRequest = useAtomQueryRunner(pullRequestEnvironment.preview, {
    reportFailure: false,
    reportDefect: false,
  });
  // The same query the side panel renders, so an Issue read here is not read again there.
  const readIssue = useAtomQueryRunner(issueDetail, { reportFailure: false, reportDefect: false });
  // A repeat click while a link is being read joins that read instead of opening it twice.
  const pending = useRef(new Map<string, Promise<unknown>>());
  return (
    url: string,
    environmentId: EnvironmentId | null,
    options?: {
      /** The caller already read N as a pull request and it was none. */
      readonly pullRequestRead?: boolean;
    },
  ): Promise<unknown> | null => {
    const capabilities =
      environmentId === null
        ? undefined
        : serverConfigs.get(environmentId)?.environment.capabilities;
    const candidate = issueLinkCandidate({
      url,
      environmentId,
      projects,
      issues: capabilities?.githubIssues === true,
      pullRequests: capabilities?.pullRequests === true,
      threadPullRequests: capabilities?.threadPullRequests === true,
    });
    const issue = parseIssueUrl(url);
    if (candidate === null || issue === null || environmentId === null) return null;
    const inFlight = pending.current.get(url);
    if (inFlight !== undefined) return inFlight;
    const pullRequestTarget = options?.pullRequestRead ? null : candidate.pullRequestTarget;
    const opening = openIssueOrPullRequestLink({
      readPullRequest:
        pullRequestTarget === null
          ? null
          : async () => {
              const result = await readPullRequest(pullRequestTarget);
              return result._tag === "Success" ? result.value.url : null;
            },
      openPullRequest: (pullRequestUrl) =>
        openChangeRequestLink(NO_MODIFIER, pullRequestUrl, undefined, environmentId),
      readIssue: async () => (await readIssue({ environmentId, input: issue }))._tag === "Success",
      openIssue: () => {
        if (threadRef === undefined) return openIssue(url, environmentId);
        useRightPanelStore.getState().openGitHubIssue(threadRef, { environmentId, url });
      },
      openExternal: async () => {
        const linkTarget = resolveLinkTarget({
          url,
          event: NO_MODIFIER,
          // `openLink` reads the setting again and reports a failed read itself.
          preference: await resolveBrowserLinkTargetPreference().catch(() => "system" as const),
          canOpenInApp: canOpenLinksInApp(threadRef),
        });
        if (
          !browserMayBlockNewTab({
            desktop: Boolean(window.desktopBridge),
            linkTarget,
            userActivationActive: navigator.userActivation?.isActive,
          })
        ) {
          return openLink(url);
        }
        // The browser would block the tab silently, so the user opens it with a fresh click.
        toastManager.add(
          stackedThreadToast({
            type: "info",
            title: m(msg("Open this link on GitHub?")),
            description: url,
            actionProps: {
              children: m(msg("Open on GitHub")),
              onClick: () => void openLink(url).catch((error: unknown) => reportFailure(error, m)),
            },
          }),
        );
      },
    })
      .catch((error: unknown) => reportFailure(error, m))
      .finally(() => pending.current.delete(url));
    pending.current.set(url, opening);
    return opening;
  };
}
