import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { describe, expect, it, vi } from "vite-plus/test";

import { sourceControlClients } from "./sourceControlClients.ts";

import {
  createThreadPullRequestWatchAction,
  parsePullRequestReference,
  resolveLinkPullRequestInput,
  threadPullRequestWatchInput,
} from "./pullRequestLinkInput.ts";

const changeRequestWebUrl = (kind: string, host: string, repository: string, number: number) =>
  sourceControlClients.get(kind).changeRequestUrl({ host, repository, number });

const project = {
  host: "github.com",
  repository: "acme/web",
  terminology: sourceControlClients.get("github").changeRequest,
  webUrl: (number: number) => changeRequestWebUrl("github", "github.com", "acme/web", number),
};

describe("resolveLinkPullRequestInput", () => {
  it.each(["git.cafe"])("canonicalizes both GitCafe routes on %s", (host) => {
    for (const [repository, route] of [
      ["web", "pull"],
      ["web", "pulls"],
      ["pull", "pull"],
      ["pull", "pulls"],
      ["pulls", "pull"],
      ["pulls", "pulls"],
    ]) {
      const url = `https://${host}/acme/${repository}/${route}/42`;
      expect(
        sourceControlClients.get("gitcafe").parseChangeRequestUrl(new URL(url)),
      ).not.toBeNull();
      expect(parsePullRequestReference(url)).toBe(url);
      expect(
        resolveLinkPullRequestInput({ reference: url, project: null, hasProject: () => true }),
      ).toEqual({
        link: {
          host,
          repository: `acme/${repository}`,
          number: 42,
          url: `https://${host}/acme/${repository}/pulls/42`,
        },
      });
    }
  });

  it.each([
    ["https://bitbucket.org/acme/web/pull-requests/42", "bitbucket.org"],
    ["https://github.acme.test/acme/web/pull/42", "github.acme.test"],
    ["https://git.acme.test/acme/web/-/merge_requests/42", "git.acme.test"],
    ["http://git.acme.test:3000/acme/web/pulls/42", "git.acme.test:3000"],
  ])("links supported host URL %s without a thread project", (url, host) => {
    expect(
      resolveLinkPullRequestInput({
        reference: ` ${url} `,
        project: null,
        hasProject: (candidate) => candidate.host === host,
      }),
    ).toEqual({ link: { host, repository: "acme/web", number: 42, url } });
  });

  it("validates the full Azure repository when resolving a browser URL", () => {
    const hasProject = (reference: { host: string; repository: string }) =>
      reference.host === "dev.azure.com" && reference.repository === "org-a/project/_git/web";
    expect(
      resolveLinkPullRequestInput({
        reference: "https://dev.azure.com/org-a/project/_git/web/pullrequest/42",
        project: null,
        hasProject,
      }),
    ).toMatchObject({ link: { repository: "org-a/project/_git/web", number: 42 } });
    expect(
      resolveLinkPullRequestInput({
        reference: "https://dev.azure.com/org-b/project/_git/web/pullrequest/42",
        project: null,
        hasProject,
      }),
    ).toMatchObject({ error: expect.stringContaining("org-b/project/_git/web") });
  });

  it("resolves a bare number against the thread's own repository", () => {
    expect(
      resolveLinkPullRequestInput({ reference: "#42", project, hasProject: () => true }),
    ).toEqual({
      link: {
        host: "github.com",
        repository: "acme/web",
        number: 42,
        url: "https://github.com/acme/web/pull/42",
      },
    });
  });

  it("keeps a self-hosted forge's port when resolving a bare number", () => {
    const url = "http://git.acme.test:3000/acme/web/pulls/42";
    expect(
      resolveLinkPullRequestInput({
        reference: "#42",
        project: { ...project, webUrl: () => url },
        hasProject: () => true,
      }),
    ).toEqual({
      link: { host: "git.acme.test:3000", repository: "acme/web", number: 42, url },
    });
  });

  it("links a URL from another repository on a host with a project", () => {
    expect(
      resolveLinkPullRequestInput({
        reference: "https://github.com/acme/api/pull/7",
        project,
        hasProject: (reference) => reference.host === "github.com",
      }),
    ).toEqual({
      link: {
        host: "github.com",
        repository: "acme/api",
        number: 7,
        url: "https://github.com/acme/api/pull/7",
      },
    });
  });

  it("refuses a URL on a host nothing is checked out from", () => {
    const result = resolveLinkPullRequestInput({
      reference: "https://gitlab.com/acme/api/-/merge_requests/7",
      project,
      hasProject: () => false,
    });
    expect(result).toMatchObject({ error: expect.stringContaining("gitlab.com") });
  });
});

describe("parsePullRequestReference", () => {
  it("accepts gh pr checkout commands with raw numbers", () => {
    expect(parsePullRequestReference("gh pr checkout 42")).toBe("42");
    expect(parsePullRequestReference("gh pr co 42")).toBe("42");
    expect(parsePullRequestReference("gh co 42")).toBe("42");
  });

  it("skips gh pr checkout options that only affect the local checkout", () => {
    expect(parsePullRequestReference("gh pr checkout 42 --force")).toBe("42");
    expect(
      parsePullRequestReference('gh pr checkout -b feature --worktree "/work trees/7" 42'),
    ).toBe("42");
  });

  it("accepts cafe pr checkout commands with numbers and GitCafe URLs", () => {
    expect(parsePullRequestReference("cafe pr checkout #42")).toBe("42");
    expect(parsePullRequestReference("cafe pr checkout https://git.cafe/acme/api/pulls/7")).toBe(
      "https://git.cafe/acme/api/pulls/7",
    );
  });

  it("accepts fj pr checkout commands", () => {
    expect(parsePullRequestReference("fj pr checkout 42")).toBe("42");
  });

  it("accepts Azure DevOps Server pull request URLs on any host", () => {
    const url = "http://scm.example.test:8080/tfs/Collection/Project/_git/Repo/pullrequest/124";
    expect(parsePullRequestReference(url)).toBe(url);
    expect(
      parsePullRequestReference("https://dev.azure.com/acme/project/_git/repo/pullrequest/0"),
    ).toBeNull();
  });

  it("rejects gh pr checkout commands that select another repository", () => {
    expect(parsePullRequestReference("gh pr checkout 42 --repo acme/other")).toBeNull();
  });

  it("rejects non-pull-request input", () => {
    expect(parsePullRequestReference("feature/my-branch")).toBeNull();
  });

  it.each([
    "#0",
    "gh pr checkout 0",
    "9007199254740992",
    "https://github.com/acme/web/pull/0",
    "https://gitlab.com/acme/web/-/merge_requests/0",
  ])("rejects %s, which names no pull request", (input) => {
    expect(parsePullRequestReference(input)).toBeNull();
  });

  it("accepts the largest safe pull request number", () => {
    expect(parsePullRequestReference("9007199254740991")).toBe("9007199254740991");
  });
});

describe("threadPullRequestWatchInput", () => {
  const threadId = ThreadId.make("parent");
  const reference: ThreadPullRequestLink = {
    host: "github.com",
    repository: "acme/web",
    number: 42,
    url: "https://github.com/acme/web/pull/42",
    source: "agent",
    linkedAt: "2026-10-18T20:00:00.000Z",
    snapshot: null,
    stack: null,
  };
  const watchInput = {
    threadId,
    host: "github.com",
    repository: "acme/web",
    number: 42,
    watching: true,
  };

  it("sends parent link intent for a descendant-only PR", () => {
    expect(
      threadPullRequestWatchInput({ threadId, reference, ownLinks: [], watching: true }),
    ).toEqual({ ...watchInput, link: { url: reference.url, source: "manual" } });
  });

  it("preserves a direct link without relinking it", () => {
    expect(
      threadPullRequestWatchInput({ threadId, reference, ownLinks: [reference], watching: true }),
    ).toEqual(watchInput);
  });

  it("recognizes direct links with normalized host and repository names", () => {
    expect(
      threadPullRequestWatchInput({
        threadId,
        reference,
        ownLinks: [{ ...reference, host: "GitHub.com", repository: "Acme/Web" }],
        watching: true,
      }),
    ).toEqual(watchInput);
  });

  it.each([{ host: "git.example.com" }, { repository: "other/web" }, { number: 43 }])(
    "does not mistake another PR for a direct link: %j",
    (other) => {
      expect(
        threadPullRequestWatchInput({
          threadId,
          reference,
          ownLinks: [{ ...reference, ...other }],
          watching: true,
        }),
      ).toEqual({ ...watchInput, link: { url: reference.url, source: "manual" } });
    },
  );

  it.each([[[]], [[reference]]])("never creates a link when stopping a watch", (ownLinks) => {
    expect(threadPullRequestWatchInput({ threadId, reference, ownLinks, watching: false })).toEqual(
      { ...watchInput, watching: false },
    );
  });
});

describe("createThreadPullRequestWatchAction", () => {
  const threadRef = {
    environmentId: EnvironmentId.make("parent-environment"),
    threadId: ThreadId.make("parent"),
  };
  const descendant = {
    id: ThreadId.make("child"),
    pullRequests: [
      {
        host: "github.com",
        repository: "acme/web",
        number: 42,
        url: "https://github.com/acme/web/pull/42",
        source: "agent",
        linkedAt: "2026-10-18T20:00:00.000Z",
        snapshot: null,
        stack: null,
      } satisfies ThreadPullRequestLink,
    ],
  };
  const reference = descendant.pullRequests[0]!;

  it("sends the parent's Watch command for a descendant-only row", async () => {
    const result = { _tag: "Success" };
    const watch = vi.fn(() => Promise.resolve(result));
    const onSetWatching = createThreadPullRequestWatchAction({ threadRef, ownLinks: [], watch });
    await expect(onSetWatching(reference, true)).resolves.toBe(result);
    expect(watch).toHaveBeenCalledOnce();
    expect(watch).toHaveBeenCalledWith({
      environmentId: "parent-environment",
      input: {
        threadId: "parent",
        host: "github.com",
        repository: "acme/web",
        number: 42,
        watching: true,
        link: { url: "https://github.com/acme/web/pull/42", source: "manual" },
      },
    });
  });

  it.each([
    {
      selection: {
        revision: 3,
        scope: {
          type: "single",
          reference: { host: "github.com", repository: "acme/web", kind: "issue", number: 7 },
        },
      },
      purposeIntent: {
        version: 1,
        intent: {
          type: "reference",
          reference: { host: "github.com", repository: "acme/web", kind: "issue", number: 7 },
        },
      },
    },
    { selection: undefined, purposeIntent: { version: 1, intent: { type: "unscoped" } } },
  ] as const)(
    "saves the thread's purpose choice on a new watch: $purposeIntent.intent.type",
    async ({ selection, purposeIntent }) => {
      const watch = vi.fn(() => Promise.resolve());
      const onSetWatching = createThreadPullRequestWatchAction({
        threadRef,
        ownLinks: [reference],
        purpose: { selection },
        watch,
      });
      await onSetWatching(reference, true);
      await onSetWatching(reference, false);
      expect(watch).toHaveBeenNthCalledWith(1, {
        environmentId: "parent-environment",
        input: {
          threadId: "parent",
          host: "github.com",
          repository: "acme/web",
          number: 42,
          watching: true,
          purposeIntent,
        },
      });
      expect(watch).toHaveBeenNthCalledWith(2, {
        environmentId: "parent-environment",
        input: {
          threadId: "parent",
          host: "github.com",
          repository: "acme/web",
          number: 42,
          watching: false,
        },
      });
    },
  );

  it.each([
    { watching: true, ownLinks: [reference] },
    { watching: false, ownLinks: [] },
  ])(
    "sends no link intent for a direct PR or Stop watching: %j",
    async ({ watching, ownLinks }) => {
      const watch = vi.fn(() => Promise.resolve());
      const onSetWatching = createThreadPullRequestWatchAction({ threadRef, ownLinks, watch });
      await onSetWatching(reference, watching);
      expect(watch).toHaveBeenCalledOnce();
      expect(watch).toHaveBeenCalledWith({
        environmentId: "parent-environment",
        input: {
          threadId: "parent",
          host: "github.com",
          repository: "acme/web",
          number: 42,
          watching,
        },
      });
    },
  );
});
