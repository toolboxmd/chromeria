import { describe, expect, it } from "@effect/vitest";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationProjectShell } from "@t3tools/contracts/orchestrationProject";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";

import * as IssueLinks from "../issueLinks/IssueLinks.ts";
import { gitHubIdentity } from "../issueLinks/IssueLinks.testFixtures.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as GitHubApi from "./IssueGitHubApi.ts";
import * as IssueService from "./IssueService.ts";

/** More repositories than one search names, so the host is read in two searches. */
const projects: ReadonlyArray<OrchestrationProjectShell> = Array.from(
  { length: 101 },
  (_, index) => ({
    id: ProjectId.make(`project-${index}`),
    title: `repo-${index}`,
    workspaceRoot: `/work/repo-${index}`,
    repositoryIdentity: gitHubIdentity(`acme/repo-${index}`),
    defaultModelSelection: null,
    scripts: [],
    createdAt: "2026-01-01T00:00:00.000Z",
    updatedAt: "2026-01-01T00:00:00.000Z",
  }),
);

const emptyPage = (viewer: string) =>
  JSON.stringify({
    data: {
      viewer: { login: viewer },
      search: { issueCount: 0, pageInfo: { hasNextPage: false, endCursor: null }, nodes: [] },
    },
  });

const page = (endCursor: string | null) =>
  JSON.stringify({
    data: {
      viewer: { login: "viewer" },
      search: {
        issueCount: 120,
        pageInfo: { hasNextPage: endCursor !== null, endCursor },
        nodes: [],
      },
    },
  });

/** Resolves no folder to a repository; the shells carry their identity. */
const noIdentities: RepositoryIdentityResolver.RepositoryIdentityResolver["Service"]["resolve"] =
  () => Effect.succeed(null);

const resolverLayer = (
  resolve: RepositoryIdentityResolver.RepositoryIdentityResolver["Service"]["resolve"],
) => Layer.mock(RepositoryIdentityResolver.RepositoryIdentityResolver)({ resolve });

/** The service over a fake GitHub whose GraphQL answers come from `graphql`. */
const serviceWith = (
  shells: ReadonlyArray<OrchestrationProjectShell>,
  graphql: GitHubApi.IssueGitHubApi["Service"]["graphql"],
  resolve = noIdentities,
) =>
  Effect.provide(
    IssueService.IssueService,
    IssueService.layer.pipe(
      Layer.provide(
        Layer.mock(GitHubApi.IssueGitHubApi)({
          credential: () =>
            Effect.succeed({ token: Redacted.make("token"), fingerprint: "account" }),
          graphql,
          rest: ({ path }) => Effect.die(new Error(`Unexpected write to ${path}`)),
        }),
      ),
      Layer.provide(
        Layer.mock(ProjectService.ProjectService)({ listShells: () => Effect.succeed(shells) }),
      ),
      Layer.provide(resolverLayer(resolve)),
      Layer.provide(
        Layer.mock(IssueLinks.IssueLinks)({
          pullRequestsOfIssueThreads: () => Effect.succeed([]),
        }),
      ),
    ),
  );

describe("IssueService.comment", () => {
  it.effect("rejects malformed repository segments before sending a write", () =>
    Effect.gen(function* () {
      const issues = yield* serviceWith(projects, () => Effect.die("unexpected request"));
      for (const repository of [
        "../repo",
        "acme/.",
        "acme/..",
        "acme//repo",
        "a/b/c",
        "acme/%2e%2e",
      ]) {
        const error = yield* Effect.flip(
          issues.comment({ host: "github.com", repository, number: 1, body: "test" }),
        );
        expect(error.operation).toBe("comment");
      }
    }),
  );
});

describe("IssueService.list", () => {
  it.effect("follows label cursors without advancing the search page", () =>
    Effect.gen(function* () {
      const labels = Array.from({ length: 22 }, (_, i) => ({ name: String(i), color: "abcdef" }));
      const issues = yield* serviceWith(projects.slice(0, 1), ({ variables }) => {
        const after = variables?.after;
        if (after === "a" || after === "b") {
          return Effect.succeed(
            JSON.stringify({
              data: {
                repository: {
                  issue: {
                    labels: {
                      nodes: after === "a" ? [labels[20]] : [labels[21]],
                      pageInfo: {
                        hasNextPage: after === "a",
                        endCursor: after === "a" ? "b" : null,
                      },
                    },
                  },
                },
              },
            }),
          );
        }
        return Effect.succeed(
          JSON.stringify({
            data: {
              viewer: { login: "viewer" },
              search: {
                issueCount: 2,
                pageInfo: { hasNextPage: true, endCursor: "search" },
                nodes: [
                  {
                    number: 1,
                    title: "Test",
                    url: "https://github.com/acme/repo-0/issues/1",
                    state: "OPEN",
                    stateReason: null,
                    repository: { nameWithOwner: "acme/repo-0" },
                    createdAt: projects[0]!.createdAt,
                    updatedAt: projects[0]!.updatedAt,
                    author: null,
                    labels: {
                      nodes: labels.slice(0, 20),
                      pageInfo: { hasNextPage: true, endCursor: "a" },
                    },
                    milestone: null,
                    comments: { totalCount: 0 },
                    parent: null,
                    subIssues: { totalCount: 0, nodes: [] },
                    issueDependenciesSummary: { blockedBy: 0 },
                    closedByPullRequestsReferences: { nodes: [] },
                  },
                ],
              },
            },
          }),
        );
      });
      const result = yield* issues.list({ state: "open" });
      expect(result.entries[0]?.labels).toEqual(labels);
      expect(result.nextCursors).toEqual({ "github.com#0": "search" });
    }),
  );

  it.effect("reads one search page per call and carries on from the cursor it returned", () =>
    Effect.gen(function* () {
      const requests = yield* Ref.make<ReadonlyArray<unknown>>([]);
      const issues = yield* serviceWith(projects.slice(0, 1), (input) =>
        Ref.updateAndGet(requests, (all) => [...all, input.variables?.after]).pipe(
          Effect.map((all) => page(all.length === 1 ? "cursor-1" : null)),
        ),
      );

      const first = yield* issues.list({ state: "open" });
      expect(yield* Ref.get(requests)).toEqual([null]);
      expect(first.nextCursors).toEqual({ "github.com#0": "cursor-1" });
      // GitHub's own match count rides along, so a reader can tell a search that stopped short.
      expect(first.matchCounts).toEqual({ "github.com#0": 120 });

      const next = yield* issues.list({ state: "open", cursors: first.nextCursors });
      expect(yield* Ref.get(requests)).toEqual([null, "cursor-1"]);
      expect(next.nextCursors).toEqual({});
    }),
  );

  it.effect("reads every search of a host under the one credential it pinned", () =>
    Effect.gen(function* () {
      // Every credential lookup returns the next account, as a `gh auth switch` mid-list would.
      const lookups = yield* Ref.make(0);
      const searches = yield* Ref.make<ReadonlyArray<string | null>>([]);
      const api = Layer.mock(GitHubApi.IssueGitHubApi)({
        credential: () =>
          Ref.updateAndGet(lookups, (count) => count + 1).pipe(
            Effect.map((count) => ({
              token: Redacted.make(`token-${count}`),
              fingerprint: `account-${count}`,
            })),
          ),
        graphql: () =>
          Effect.gen(function* () {
            const pinned = yield* GitHubApi.PinnedGitHubCredential;
            yield* Ref.update(searches, (all) => [...all, pinned?.credentialFingerprint ?? null]);
            return emptyPage(pinned?.credentialFingerprint ?? "unpinned");
          }),
      });
      const issues = yield* Effect.provide(
        IssueService.IssueService,
        IssueService.layer.pipe(
          Layer.provide(api),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              listShells: () => Effect.succeed(projects),
            }),
          ),
          Layer.provide(resolverLayer(noIdentities)),
          Layer.provide(
            Layer.mock(IssueLinks.IssueLinks)({
              pullRequestsOfIssueThreads: () => Effect.succeed([]),
            }),
          ),
        ),
      );

      const result = yield* issues.list({ state: "open" });
      expect(yield* Ref.get(lookups)).toBe(1);
      expect(yield* Ref.get(searches)).toEqual(["account-1", "account-1"]);
      expect(result.viewers).toEqual([{ host: "github.com", login: "account-1" }]);
      expect(result.errors).toEqual([]);
    }),
  );
});

describe("IssueService.counts", () => {
  const key = (index: number) => `github.com acme/repo-${index}`;
  /** A project on a second GitHub host. */
  const enterprise: OrchestrationProjectShell = {
    ...projects[0]!,
    id: ProjectId.make("enterprise"),
    repositoryIdentity: {
      ...gitHubIdentity("corp/tool"),
      canonicalKey: "github.corp.example/corp/tool",
    },
  };
  /** Each search of a request answered with its own number: `count3` matches 3 Issues. */
  const numbered = (input: GitHubApi.GitHubGraphQlInput) =>
    JSON.stringify({
      data: Object.fromEntries(
        Object.keys(input.variables ?? {}).map((variable, index) => [
          variable.replace("_q", ""),
          { issueCount: index },
        ]),
      ),
    });

  it.effect("counts the named repositories in one request per host, three searches a chunk", () =>
    Effect.gen(function* () {
      const requests = yield* Ref.make<ReadonlyArray<GitHubApi.GitHubGraphQlInput>>([]);
      const issues = yield* serviceWith([...projects, enterprise], (input) =>
        Ref.update(requests, (all) => [...all, input]).pipe(Effect.as(numbered(input))),
      );

      // 101 repositories on one host are two of the list's chunks: six searches, one request.
      const everything = yield* issues.counts({
        repositories: projects.map((_, index) => key(index)),
      });
      const [first, ...rest] = yield* Ref.get(requests);
      expect(rest).toEqual([]);
      const searches = Object.values(first?.variables ?? {}) as ReadonlyArray<string>;
      expect(searches.map((q) => q.split(" repo:").length - 1)).toEqual([100, 100, 100, 1, 1, 1]);
      // The clock of an effect test stands at the epoch, seven days after this instant.
      expect(searches.map((q) => q.split(" repo:")[0])).toEqual([
        "is:issue is:open",
        "is:issue created:>=1969-12-25T00:00:00Z",
        "is:issue is:closed closed:>=1969-12-25T00:00:00Z",
        "is:issue is:open",
        "is:issue created:>=1969-12-25T00:00:00Z",
        "is:issue is:closed closed:>=1969-12-25T00:00:00Z",
      ]);
      expect(everything).toEqual({ open: 0 + 3, filed: 1 + 4, closed: 2 + 5 });

      // Only what a read names is counted, and each host it names is asked once.
      yield* Ref.set(requests, []);
      const two = yield* issues.counts({
        repositories: [key(7), "github.corp.example corp/tool"],
      });
      expect(
        (yield* Ref.get(requests)).map((input) => [input.host, Object.values(input.variables!)[0]]),
      ).toEqual([
        ["github.com", "is:issue is:open repo:acme/repo-7"],
        ["github.corp.example", "is:issue is:open repo:corp/tool"],
      ]);
      expect(two).toEqual({ open: 0, filed: 2, closed: 4 });
    }),
  );

  it.effect("fails rather than answer for a part of the repositories named", () =>
    Effect.gen(function* () {
      const both = [key(0), "github.corp.example corp/tool"];
      const cases: ReadonlyArray<{
        readonly repositories: ReadonlyArray<string>;
        /** GitHub's answer to one host's request; null for a request that fails. */
        readonly answer: (input: GitHubApi.GitHubGraphQlInput) => string | null;
        readonly asked: boolean;
      }> = [
        // A repository that is not this server's project: refused before GitHub is asked.
        {
          repositories: [key(0), "github.com acme/not-a-project"],
          answer: numbered,
          asked: false,
        },
        // One of two hosts cannot be read.
        {
          repositories: both,
          answer: (input) => (input.host === "github.com" ? numbered(input) : null),
          asked: true,
        },
        // An answer that lacks one of its three searches.
        {
          repositories: both,
          answer: () =>
            JSON.stringify({ data: { count0: { issueCount: 4 }, count1: { issueCount: 1 } } }),
          asked: true,
        },
      ];
      for (const { repositories, answer, asked } of cases) {
        const reads = yield* Ref.make(0);
        const issues = yield* serviceWith([projects[0]!, enterprise], (input) =>
          Ref.update(reads, (count) => count + 1).pipe(
            Effect.flatMap(() => {
              const raw = answer(input);
              return raw === null
                ? Effect.fail(
                    new GitHubApi.GitHubApiRequestError({
                      host: input.host,
                      operation: input.operation,
                      cause: new Error("offline"),
                    }),
                  )
                : Effect.succeed(raw);
            }),
          ),
        );
        const error = yield* issues.counts({ repositories }).pipe(Effect.flip);
        expect(error).toMatchObject({ _tag: "IssueOperationError", operation: "countIssues" });
        expect((yield* Ref.get(reads)) > 0).toBe(asked);
      }
    }),
  );

  it.effect("gives up at its deadline instead of holding its reader", () =>
    Effect.gen(function* () {
      const issues = yield* serviceWith(projects.slice(0, 1), () => Effect.never);
      const read = yield* issues
        .counts({ repositories: [key(0)] })
        .pipe(Effect.flip, Effect.forkChild);
      yield* TestClock.adjust(IssueService.ISSUE_COUNTS_DEADLINE);
      expect(yield* Fiber.join(read)).toMatchObject({
        _tag: "IssueOperationError",
        detail: "GitHub did not answer the Issue counts in time.",
      });
    }),
  );
});

describe("IssueService.states", () => {
  // A project shell carries its identity only while the one-minute enrichment cache holds it;
  // the links panel rereads every minute, so its reads often arrive just after it expired.
  it.effect("reads linked Issues while a project's identity is not cached", () =>
    Effect.gen(function* () {
      const uncached: OrchestrationProjectShell = {
        ...projects[0]!,
        workspaceRoot: "/work/contextmd",
        repositoryIdentity: null,
      };
      const issues = yield* serviceWith(
        [uncached],
        () =>
          Effect.succeed(
            JSON.stringify({
              data: {
                issue0: {
                  state: "OPEN",
                  stateReason: null,
                  title: "Capture: extract and judge one machine's sessions",
                  updatedAt: "2026-10-13T10:57:29Z",
                  author: { login: "lukemaj", avatarUrl: "https://avatars.example/lukemaj" },
                },
              },
            }),
          ),
        (cwd) =>
          Effect.succeed(cwd === "/work/contextmd" ? gitHubIdentity("toolboxmd/contextmd") : null),
      );

      const result = yield* issues.states({
        issues: [{ host: "github.com", repository: "toolboxmd/contextmd", number: 7 }],
      });
      expect(result.issues.map((entry) => [entry.number, entry.state, entry.title])).toEqual([
        [7, "open", "Capture: extract and judge one machine's sessions"],
      ]);
    }),
  );
});

describe("IssueService.readFeatureMap", () => {
  const contextmd: OrchestrationProjectShell = {
    ...projects[0]!,
    id: ProjectId.make("contextmd"),
    workspaceRoot: "/work/contextmd",
    repositoryIdentity: gitHubIdentity("toolboxmd/contextmd"),
  };
  const map = [
    "# Map",
    "",
    "```mermaid",
    "flowchart TD",
    '    C["Capture"]',
    "    %% C: #7 PR #22",
    '    SR["Serve report"]',
    "    %% SR: PR #38 #15",
    "    C --> SR",
    "```",
  ].join("\n");
  const head = JSON.stringify({
    data: { repository: { defaultBranchRef: { name: "main", target: { oid: "3f2a1c0abc" } } } },
  });
  const blob = (text: string | null) =>
    JSON.stringify({ data: { repository: { object: text === null ? null : { text } } } });
  const issuesPage = (numbers: ReadonlyArray<number>, endCursor: string | null) => ({
    repository: {
      issues: {
        pageInfo: { hasNextPage: endCursor !== null, endCursor },
        nodes: numbers.map((number) => ({
          number,
          title: `Issue ${number}`,
          url: `https://github.com/toolboxmd/contextmd/issues/${number}`,
        })),
      },
    },
  });
  const openIssue = {
    __typename: "Issue",
    url: "https://github.com/toolboxmd/contextmd/issues/7",
    state: "OPEN",
    stateReason: null,
    labels: { pageInfo: { hasNextPage: false }, nodes: [] },
    closedByPullRequestsReferences: { pageInfo: { hasNextPage: false }, nodes: [] },
  };

  it.effect(
    "reads the map at the default branch's head commit, then every ref and open Issue",
    () =>
      Effect.gen(function* () {
        const requests = yield* Ref.make<ReadonlyArray<GitHubApi.GitHubGraphQlInput>>([]);
        const issues = yield* serviceWith([contextmd], (input) =>
          Ref.updateAndGet(requests, (all) => [...all, input]).pipe(
            Effect.map(() => {
              if (input.operation === "featureMapHead") return head;
              if (input.operation === "featureMapFile") return blob(map);
              const after = input.variables?.after ?? null;
              return JSON.stringify({
                data:
                  after === null
                    ? {
                        ref0: openIssue,
                        ref1: null,
                        ref2: null,
                        ref3: null,
                        ...issuesPage([7, 9], "c1"),
                      }
                    : issuesPage([15], null),
              });
            }),
          ),
        );

        const snapshot = yield* issues.readFeatureMap({ projectId: contextmd.id });
        const sent = yield* Ref.get(requests);
        expect(sent.map((input) => input.operation)).toEqual([
          "featureMapHead",
          "featureMapFile",
          "featureMapFacts",
          "featureMapFacts",
        ]);
        // The file is read at the commit the head read returned, not at a moving branch name.
        expect(sent[1]?.variables).toMatchObject({ expression: "3f2a1c0abc:docs/map.md" });
        if (snapshot._tag !== "Map") throw new Error(`expected a map, got ${snapshot._tag}`);
        expect(snapshot).toMatchObject({
          host: "github.com",
          repository: "toolboxmd/contextmd",
          branch: "main",
          commit: "3f2a1c0abc",
          openIssuesPartial: false,
        });
        expect(snapshot.parts.map((part) => part.id)).toEqual(["C", "SR"]);
        expect(snapshot.facts.map((fact) => [fact.number, fact.fact?.kind ?? null])).toEqual([
          [7, "issue"],
          [22, null],
          [38, null],
          [15, null],
        ]);
        expect(snapshot.openIssues.map((issue) => issue.number)).toEqual([7, 9, 15]);
      }),
  );

  it.effect("answers NoMap when the default branch has no docs/map.md", () =>
    Effect.gen(function* () {
      const issues = yield* serviceWith([contextmd], (input) =>
        Effect.succeed(input.operation === "featureMapHead" ? head : blob(null)),
      );
      const snapshot = yield* issues.readFeatureMap({ projectId: contextmd.id });
      expect(snapshot).toMatchObject({ _tag: "NoMap", reason: "missing", commit: "3f2a1c0abc" });
    }),
  );

  it.effect("keeps reading refs without repeating exhausted or capped open Issues", () =>
    Effect.gen(function* () {
      const refs = Array.from({ length: 501 }, (_, i) => `#${i + 1}`).join(" ");
      const largeMap = map.replace("#7 PR #22", refs);
      for (const capped of [false, true]) {
        const pages = capped ? 5 : 1;
        const requests = yield* Ref.make<ReadonlyArray<GitHubApi.GitHubGraphQlInput>>([]);
        const issues = yield* serviceWith([contextmd], (input) => {
          if (input.operation === "featureMapHead") return Effect.succeed(head);
          if (input.operation === "featureMapFile") return Effect.succeed(blob(largeMap));
          return Ref.updateAndGet(requests, (all) => [...all, input]).pipe(
            Effect.map(({ length }) =>
              JSON.stringify({
                data: input.query.includes("issues(states: OPEN")
                  ? issuesPage([length], capped ? `cursor-${length}` : null)
                  : { ref0: { ...openIssue, url: input.variables?.ref0_url } },
              }),
            ),
          );
        });
        const snapshot = yield* issues.readFeatureMap({ projectId: contextmd.id });
        const sent = yield* Ref.get(requests);
        expect(sent).toHaveLength(6);
        for (const request of sent.slice(pages)) {
          expect(request.query).not.toMatch(/issues\(states: OPEN|\$(owner|name|after)\b/u);
          expect(
            Object.keys(request.variables ?? {}).every((key) => /^ref\d+_url$/u.test(key)),
          ).toBe(true);
        }
        if (snapshot._tag !== "Map") throw new Error("expected map");
        expect(snapshot.openIssuesPartial).toBe(capped);
        expect(snapshot.openIssues).toHaveLength(pages);
        expect(snapshot.facts.at(-1)).toMatchObject({ number: 501, fact: { kind: "issue" } });
      }
    }),
  );

  it.effect("stops reading open Issues at the cap and marks the gap partial", () =>
    Effect.gen(function* () {
      const facts = yield* Ref.make(0);
      const issues = yield* serviceWith([contextmd], (input) => {
        if (input.operation === "featureMapHead") return Effect.succeed(head);
        if (input.operation === "featureMapFile") return Effect.succeed(blob(map));
        return Ref.updateAndGet(facts, (count) => count + 1).pipe(
          Effect.map((count) => JSON.stringify({ data: issuesPage([count], `cursor-${count}`) })),
        );
      });
      const snapshot = yield* issues.readFeatureMap({ projectId: contextmd.id });
      expect(yield* Ref.get(facts)).toBe(5);
      expect(snapshot).toMatchObject({ _tag: "Map", openIssuesPartial: true });
    }),
  );

  it.effect("fails, rather than answering an empty map, when GitHub cannot be read", () =>
    Effect.gen(function* () {
      const issues = yield* serviceWith([contextmd], (input) =>
        Effect.fail(
          new GitHubApi.GitHubApiRequestError({
            host: input.host,
            operation: input.operation,
            cause: new Error("offline"),
          }),
        ),
      );
      const error = yield* issues.readFeatureMap({ projectId: contextmd.id }).pipe(Effect.flip);
      expect(error).toMatchObject({
        _tag: "IssueOperationError",
        detail: "Could not reach GitHub at github.com.",
      });
    }),
  );

  it.effect("refuses a project that is not on GitHub before any read", () =>
    Effect.gen(function* () {
      let reads = 0;
      const issues = yield* serviceWith([contextmd], () => {
        reads++;
        return Effect.succeed(head);
      });
      const error = yield* issues
        .readFeatureMap({ projectId: ProjectId.make("elsewhere") })
        .pipe(Effect.flip);
      expect(error._tag).toBe("IssueOperationError");
      expect(reads).toBe(0);
    }),
  );
});
