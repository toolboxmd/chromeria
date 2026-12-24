import type {
  FeatureMapReadInput,
  FeatureMapRefFact,
  FeatureMapSnapshot,
} from "@t3tools/contracts/featureMap";
import { gitHubRepositoryOf } from "@t3tools/contracts/issueLinks";
import {
  type GitHubIssueCommentInput,
  type GitHubIssueCountsInput,
  type GitHubIssueCountsResult,
  type GitHubIssueDetail,
  type GitHubIssueListEntry,
  type GitHubIssueListInput,
  type IssueListRepository,
  type GitHubIssueListResult,
  GitHubIssueOperationError,
  type IssuePullRequest,
  type GitHubIssueRef,
  type GitHubIssueSetStateInput,
  type IssueStatesInput,
  type IssueStatesResult,
} from "@t3tools/contracts/issues";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";

import * as IssueLinks from "../issueLinks/IssueLinks.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import { sourceControlDefinitions } from "../sourceControl/sourceControlDefinitions.ts";
import {
  decodeFeatureMapFactsJson,
  decodeFeatureMapFileJson,
  decodeFeatureMapHeadJson,
  FEATURE_MAP_FILE_QUERY,
  FEATURE_MAP_HEAD_QUERY,
  FEATURE_MAP_OPEN_ISSUE_PAGES,
  FEATURE_MAP_PATH,
  FEATURE_MAP_REFS_PER_READ,
  featureMapFactsDocument,
  featureMapFactsOf,
  featureMapRefsOf,
  parseFeatureMapFile,
} from "./featureMap.ts";
import * as GitHubApi from "./IssueGitHubApi.ts";
import type { GraphQlDocument } from "./gitHubDocuments.ts";
import {
  decodeIssueLabelsJson,
  ISSUE_LABELS_QUERY,
  isIssueRepository,
  type GitHubIssueSearchNode,
  decodeIssueCountsJson,
  decodeIssueDetailJson,
  decodeIssueStatesJson,
  issueCountsGraphQlDocument,
  issueCountsOf,
  issueDetailOf,
  decodeIssueSearchJson,
  decodeViewerJson,
  type GitHubIssueSearchJson,
  ISSUE_DETAIL_GRAPHQL_QUERY,
  ISSUE_SEARCH_MAX_ROWS,
  issueLinkOf,
  issueSearchGraphQlDocument,
  issueSearchQuery,
  issueStatesGraphQlDocument,
  issueStatesOf,
  LINKED_PULL_REQUEST_MAX,
  linkedPullRequestsGraphQlDocument,
  linkedPullRequestsOf,
  pullRequestOf,
  repositoryParts,
} from "./gitHubIssues.ts";

/** Repositories named in one search, as the pull request listing chunks them. */
const REPOSITORY_SEARCH_CHUNK = 100;
const DEFAULT_LIMIT = 50;
const SEARCH_CONCURRENCY = 4;
/**
 * How long a counts read may take. One request held the counts of 105 repositories in 1.0 to
 * 1.3 s and of the 1000 a read may name (30 searches) in 1.9 to 2.8 s; this leaves room for a
 * wait on a request slot behind the list's pages.
 */
export const ISSUE_COUNTS_DEADLINE = Duration.seconds(8);
/** The week `filed` and `closed` cover: the 168 hours before the read. */
const COUNTS_WINDOW = Duration.days(7);

export class IssueService extends Context.Service<
  IssueService,
  {
    readonly list: (
      input: GitHubIssueListInput,
    ) => Effect.Effect<GitHubIssueListResult, GitHubIssueOperationError>;
    readonly detail: (
      input: GitHubIssueRef,
    ) => Effect.Effect<GitHubIssueDetail, GitHubIssueOperationError>;
    /** Only the current state of each Issue, one request per host; for the thread links panel. */
    readonly states: (
      input: IssueStatesInput,
    ) => Effect.Effect<IssueStatesResult, GitHubIssueOperationError>;
    /**
     * The open total and the week's filed and closed over exactly the repositories named, within
     * `ISSUE_COUNTS_DEADLINE`. It fails rather than answer for only some of them.
     */
    readonly counts: (
      input: GitHubIssueCountsInput,
    ) => Effect.Effect<GitHubIssueCountsResult, GitHubIssueOperationError>;
    readonly comment: (
      input: GitHubIssueCommentInput,
    ) => Effect.Effect<void, GitHubIssueOperationError>;
    readonly setState: (
      input: GitHubIssueSetStateInput,
    ) => Effect.Effect<void, GitHubIssueOperationError>;
    /** A project's feature map and its refs' GitHub facts, read as one snapshot. */
    readonly readFeatureMap: (
      input: FeatureMapReadInput,
    ) => Effect.Effect<FeatureMapSnapshot, GitHubIssueOperationError>;
  }
>()("t3/issues/IssueService") {}

type OpenIssuePage = {
  readonly pageInfo: { readonly hasNextPage: boolean; readonly endCursor: string | null };
  readonly nodes: ReadonlyArray<{
    readonly number: number;
    readonly title: string;
    readonly url: string;
  } | null>;
};

interface Workspace {
  readonly repositories: ReadonlyArray<IssueListRepository>;
  readonly unsupported: ReadonlyArray<{ readonly host: string; readonly repository: string }>;
}

type WorkspaceRepository = Workspace["repositories"][number];

interface Search {
  readonly key: string;
  readonly host: string;
  readonly chunk: ReadonlyArray<WorkspaceRepository>;
}

interface SearchAnswer {
  readonly search: Search;
  readonly rows: GitHubIssueSearchJson | null;
  readonly linked: ReadonlyArray<IssuePullRequest>;
  readonly error: GitHubIssueOperationError | null;
}

const failure = (operation: string, cause: unknown, fallback: string) =>
  new GitHubIssueOperationError({
    operation,
    detail:
      cause instanceof Error && cause.message.trim().length > 0 ? cause.message.trim() : fallback,
  });

const requireRepository = (repository: string, operation: string) =>
  isIssueRepository(repository)
    ? Effect.succeed(repository)
    : Effect.fail(
        new GitHubIssueOperationError({
          operation,
          detail: "Expected a repository in owner/name form.",
        }),
      );

/** The searches that read `repositories`: per host, chunks of what one search names. */
const searchesOf = (repositories: ReadonlyArray<WorkspaceRepository>): ReadonlyArray<Search> => {
  const byHost = new Map<string, Array<WorkspaceRepository>>();
  for (const repository of repositories) {
    const group = byHost.get(repository.host) ?? [];
    group.push(repository);
    byHost.set(repository.host, group);
  }
  return [...byHost].flatMap(([host, group]) => {
    const chunks: Array<Search> = [];
    for (let start = 0; start < group.length; start += REPOSITORY_SEARCH_CHUNK) {
      const chunk = group.slice(start, start + REPOSITORY_SEARCH_CHUNK);
      chunks.push({ key: `${host}#${start / REPOSITORY_SEARCH_CHUNK}`, host, chunk });
    }
    return chunks;
  });
};

const make = Effect.gen(function* () {
  const api = yield* GitHubApi.IssueGitHubApi;
  const projects = yield* ProjectService.ProjectService;
  const repositoryIdentities = yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
  const issueLinks = yield* IssueLinks.IssueLinks;

  /**
   * Pull requests of threads that link to an Issue on `host`, newest link first, at most
   * `LINKED_PULL_REQUEST_MAX`; the rest are left out and logged.
   */
  const linkedPullRequestCandidates = (host: string) =>
    issueLinks.pullRequestsOfIssueThreads(host).pipe(
      Effect.tap((candidates) =>
        candidates.length > LINKED_PULL_REQUEST_MAX
          ? Effect.logWarning("Reading only the newest thread-linked pull requests", {
              host,
              candidates: candidates.length,
              read: LINKED_PULL_REQUEST_MAX,
            })
          : Effect.void,
      ),
      Effect.map((candidates) => candidates.slice(0, LINKED_PULL_REQUEST_MAX)),
      Effect.catch((cause) =>
        Effect.logWarning("Could not read thread-linked pull requests", cause).pipe(
          Effect.as<ReadonlyArray<{ repository: string; number: number }>>([]),
        ),
      ),
    );

  const workspace = projects.listShells().pipe(
    Effect.mapError((cause) =>
      failure("listProjects", cause, "The project list could not be read."),
    ),
    // A shell carries its identity only while a short cache holds it, and resolves a missing one
    // in the background. A read needs it now, so it waits for the missing ones, as pull request
    // discovery does.
    Effect.flatMap((shells) =>
      Effect.forEach(
        shells,
        (shell) =>
          shell.repositoryIdentity
            ? Effect.succeed(shell)
            : repositoryIdentities.resolve(shell.workspaceRoot).pipe(
                Effect.orElseSucceed(() => null),
                Effect.map((repositoryIdentity) => ({ ...shell, repositoryIdentity })),
              ),
        { concurrency: 16 },
      ),
    ),
    Effect.map((shells): Workspace => {
      const repositories: Array<IssueListRepository> = [];
      const unsupported: Array<{ host: string; repository: string }> = [];
      const seen = new Set<string>();
      for (const project of shells) {
        const identity = project.repositoryIdentity;
        if (!identity) continue;
        // A fork checkout lists its own repository's Issues, not the upstream it tracks.
        const gitHub = gitHubRepositoryOf(identity);
        const selector = sourceControlDefinitions.repositorySelector(identity);
        const host =
          gitHub?.host ?? sourceControlDefinitions.changeRequestHost(identity, identity.provider);
        const repository = gitHub?.repository ?? selector;
        if (repository === null || host === undefined) continue;
        // Worktrees of one repository are separate projects; count and list the repository once.
        const key = `${host} ${repository.toLowerCase()}`;
        if (seen.has(key)) continue;
        seen.add(key);
        if (gitHub === null) {
          unsupported.push({ host, repository });
          continue;
        }
        repositories.push({
          host,
          repository,
          projectId: project.id,
          projectTitle: project.title,
        });
      }
      return { repositories, unsupported };
    }),
  );

  const graphqlRead = <A>(input: {
    readonly host: string;
    readonly operation: string;
    readonly document: GraphQlDocument;
    readonly decode: (raw: string) => Result.Result<A, unknown>;
  }) =>
    api
      .graphql({
        host: input.host,
        operation: input.operation,
        query: input.document.query,
        variables: input.document.variables,
      })
      .pipe(
        Effect.mapError((cause) => failure(input.operation, cause, "GitHub could not be read.")),
        Effect.flatMap((raw) => {
          const decoded = input.decode(raw.trim());
          return Result.isSuccess(decoded)
            ? Effect.succeed(decoded.success)
            : Effect.fail(
                new GitHubIssueOperationError({
                  operation: input.operation,
                  detail: "GitHub answered in an unexpected shape.",
                }),
              );
        }),
      );

  const completeLabels = Effect.fn("IssueService.completeLabels")(function* (
    host: string,
    node: GitHubIssueSearchNode,
  ) {
    const nodes = [...node.labels.nodes];
    let page = node.labels;
    const seen = new Set<string>();
    while (page.pageInfo.hasNextPage) {
      const after = page.pageInfo.endCursor;
      if (after === null || seen.has(after)) {
        return yield* new GitHubIssueOperationError({
          operation: "issueLabels",
          detail: "GitHub did not advance the label cursor.",
        });
      }
      seen.add(after);
      const answer = yield* graphqlRead({
        host,
        operation: "issueLabels",
        document: {
          query: ISSUE_LABELS_QUERY,
          variables: {
            ...repositoryParts(node.repository.nameWithOwner),
            number: node.number,
            after,
          },
        },
        decode: decodeIssueLabelsJson,
      });
      page = answer.data.repository.issue.labels;
      nodes.push(...page.nodes);
    }
    return nodes;
  });

  /**
   * Only hosts of this environment's GitHub projects are read or written: a request names its
   * host itself, and the server's GitHub credential must never go to a host the client chose.
   */
  const requireHost = (host: string, operation: string) =>
    workspace.pipe(
      Effect.flatMap(({ repositories }) =>
        repositories.some((candidate) => candidate.host === host.toLowerCase())
          ? Effect.succeed(host.toLowerCase())
          : Effect.fail(
              new GitHubIssueOperationError({
                operation,
                detail: `No project on ${host} to read Issues through.`,
              }),
            ),
      ),
    );

  /**
   * One credential per host for the whole list, read once and pinned on each of its requests: a
   * `gh auth switch` mid-list cannot mix two accounts' rows, nor credit one account's review
   * marks to the other's viewer.
   */
  const pinnedCredentials = (hosts: ReadonlyArray<string>) =>
    Effect.forEach(hosts, (host) =>
      api.credential(host).pipe(
        Effect.map((held) => ({
          host,
          token: held.token,
          credentialFingerprint: held.fingerprint,
        })),
        Effect.mapError((cause) => failure("searchIssues", cause, "GitHub could not be read.")),
        Effect.cached,
        Effect.map((pinned) => [host, pinned] as const),
      ),
    ).pipe(
      Effect.map(
        (pins) =>
          <A, E, R>(host: string, read: Effect.Effect<A, E, R>) =>
            read.pipe(
              Effect.provideServiceEffect(
                GitHubApi.PinnedGitHubCredential,
                pins.find(([pinnedHost]) => pinnedHost === host)![1],
              ),
            ),
      ),
    );

  const list: IssueService["Service"]["list"] = Effect.fn("IssueService.list")(function* (input) {
    const { repositories, unsupported } = yield* workspace;
    const wanted =
      input.repositories === undefined
        ? repositories
        : repositories.filter((repository) =>
            input.repositories!.some(
              (key) =>
                key.toLowerCase() === `${repository.host} ${repository.repository}`.toLowerCase(),
            ),
          );
    const searches = searchesOf(wanted);
    // A continuation reads only the searches it names.
    const reads =
      input.cursors === undefined
        ? searches
        : searches.filter((search) => input.cursors![search.key] !== undefined);
    const limit = Math.min(input.limit ?? DEFAULT_LIMIT, ISSUE_SEARCH_MAX_ROWS);
    // A server whose repositories the list does not search still reads its thread-linked pull
    // requests: an Issue another server lists can be linked to a thread here.
    const searchedHosts = new Set(searches.map((search) => search.host));
    const linkedOnlyHosts =
      input.cursors === undefined
        ? [...new Set(repositories.map((repository) => repository.host))].filter(
            (host) => !searchedHosts.has(host),
          )
        : [];
    const pinned = yield* pinnedCredentials([
      ...new Set([...reads.map((search) => search.host), ...linkedOnlyHosts]),
    ]);
    const answers = yield* Effect.forEach(
      reads,
      (search): Effect.Effect<SearchAnswer> => {
        const q = issueSearchQuery({
          repositories: search.chunk.map((repository) => repository.repository),
          state: input.state,
          sort: input.sort,
          query: input.query,
          labels: input.labels,
          milestone: input.milestone,
        });
        if (q === null) return Effect.succeed({ search, rows: null, linked: [], error: null });
        const after = input.cursors?.[search.key];
        // A host's thread-linked pull requests ride along with its first search's first page.
        const withLinked = after === undefined && search.key === `${search.host}#0`;
        return (withLinked ? linkedPullRequestCandidates(search.host) : Effect.succeed([])).pipe(
          Effect.flatMap((candidates) =>
            pinned(
              search.host,
              // One page per call, from the client's cursor: "Load more" asks for the next.
              graphqlRead({
                host: search.host,
                operation: "searchIssues",
                document: issueSearchGraphQlDocument({
                  rows: limit,
                  q,
                  after,
                  linkedPullRequests: candidates,
                  host: search.host,
                }),
                decode: (raw) =>
                  Result.map(decodeIssueSearchJson(raw), (rows) => ({
                    rows,
                    linked: candidates.length === 0 ? [] : linkedPullRequestsOf(search.host, raw),
                  })),
              }),
            ),
          ),
          Effect.map(({ rows, linked }) => ({ search, rows, linked, error: null })),
          Effect.catch((error) => Effect.succeed({ search, rows: null, linked: [], error })),
        );
      },
      { concurrency: SEARCH_CONCURRENCY },
    );
    const linkedOnly = yield* Effect.forEach(
      linkedOnlyHosts,
      (host) =>
        linkedPullRequestCandidates(host).pipe(
          Effect.flatMap((candidates) =>
            candidates.length === 0
              ? Effect.succeed(null)
              : pinned(
                  host,
                  graphqlRead({
                    host,
                    operation: "readLinkedPullRequests",
                    document: linkedPullRequestsGraphQlDocument(candidates, host),
                    decode: (raw) =>
                      Result.map(decodeViewerJson(raw), (answer) => ({
                        host,
                        viewer: answer.data.viewer.login,
                        linked: linkedPullRequestsOf(host, raw),
                      })),
                  }),
                ),
          ),
          // Only status inputs are missing then; the list itself is complete.
          Effect.catch((error) =>
            Effect.logWarning("Could not read thread-linked pull requests", error).pipe(
              Effect.as(null),
            ),
          ),
        ),
      { concurrency: SEARCH_CONCURRENCY },
    );

    const entries: Array<GitHubIssueListEntry> = [];
    const errors: Array<{ host: string; message: string }> = [];
    const nextCursors: Record<string, string> = {};
    const matchCounts: Record<string, number> = {};
    const viewers = new Map<string, string>();
    const linkedPullRequests: Array<IssuePullRequest> = [];
    for (const { search, rows, linked, error } of answers) {
      if (error !== null) errors.push({ host: search.host, message: error.detail });
      if (rows === null) continue;
      const page = rows.data.search;
      viewers.set(search.host, rows.data.viewer.login);
      matchCounts[search.key] = page.issueCount;
      linkedPullRequests.push(...linked);
      if (page.pageInfo.hasNextPage && page.pageInfo.endCursor !== null) {
        nextCursors[search.key] = page.pageInfo.endCursor;
      }
      for (const node of page.nodes) {
        const owner = search.chunk.find(
          (repository) =>
            repository.repository.toLowerCase() === node.repository.nameWithOwner.toLowerCase(),
        );
        if (owner === undefined) continue;
        const labels = node.labels.pageInfo.hasNextPage
          ? yield* pinned(search.host, completeLabels(search.host, node)).pipe(
              Effect.catch((error) => {
                errors.push({ host: search.host, message: error.detail });
                return Effect.succeed(node.labels.nodes);
              }),
            )
          : node.labels.nodes;
        entries.push({
          ...issueLinkOf(search.host, node),
          projectId: owner.projectId,
          projectTitle: owner.projectTitle,
          author: node.author?.login || null,
          labels: labels.filter((label) => label.name.trim().length > 0),
          milestone: node.milestone?.title.trim() || null,
          commentCount: node.comments.totalCount,
          createdAt: node.createdAt,
          updatedAt: node.updatedAt,
          parent: node.parent === null ? null : issueLinkOf(search.host, node.parent),
          subIssues: node.subIssues.nodes.map((child) => issueLinkOf(search.host, child)),
          subIssueCount: node.subIssues.totalCount,
          openBlockerCount: node.issueDependenciesSummary.blockedBy,
          closingPullRequests: node.closedByPullRequestsReferences.nodes.flatMap((pullRequest) =>
            pullRequest === null ? [] : [pullRequestOf(search.host, pullRequest)],
          ),
        });
      }
    }
    for (const answer of linkedOnly) {
      if (answer === null) continue;
      viewers.set(answer.host, answer.viewer);
      linkedPullRequests.push(...answer.linked);
    }
    return {
      repositories,
      unsupported,
      errors,
      entries,
      viewers: [...viewers].map(([host, login]) => ({ host, login })),
      linkedPullRequests,
      nextCursors,
      matchCounts,
    };
  });

  const detail: IssueService["Service"]["detail"] = Effect.fn("IssueService.detail")(
    function* (input) {
      const host = yield* requireHost(input.host, "issueDetail");
      const { owner, name } = repositoryParts(
        yield* requireRepository(input.repository, "issueDetail"),
      );
      const answer = yield* graphqlRead({
        host,
        operation: "issueDetail",
        document: {
          query: ISSUE_DETAIL_GRAPHQL_QUERY,
          variables: { owner, name, number: input.number },
        },
        decode: decodeIssueDetailJson,
      });
      const issue = answer.data.repository?.issue ?? null;
      if (issue === null) {
        return yield* new GitHubIssueOperationError({
          operation: "issueDetail",
          detail: `${input.repository}#${input.number} was not found.`,
        });
      }
      return issueDetailOf(host, issue);
    },
  );

  const states: IssueService["Service"]["states"] = Effect.fn("IssueService.states")(
    function* (input) {
      const byHost = new Map<string, Array<GitHubIssueRef>>();
      for (const issue of input.issues) {
        const host = issue.host.toLowerCase();
        byHost.set(host, [...(byHost.get(host) ?? []), issue]);
      }
      const read = yield* Effect.forEach(
        [...byHost],
        ([host, issues]) =>
          Effect.gen(function* () {
            const document = issueStatesGraphQlDocument(issues, host);
            if (document === null) return issueStatesOf(issues, {});
            const answer = yield* graphqlRead({
              host: yield* requireHost(host, "issueStates"),
              operation: "issueStates",
              document,
              decode: decodeIssueStatesJson,
            });
            return issueStatesOf(issues, answer.data);
          }),
        { concurrency: SEARCH_CONCURRENCY },
      );
      return { issues: read.flat() };
    },
  );

  const counts: IssueService["Service"]["counts"] = Effect.fn("IssueService.counts")(
    function* (input) {
      const { repositories } = yield* workspace;
      const asked = new Set(input.repositories.map((key) => key.toLowerCase()));
      const wanted = repositories.filter((repository) =>
        asked.has(`${repository.host} ${repository.repository}`.toLowerCase()),
      );
      // Left out quietly, a repository this server does not list would make the totals a part
      // of what was asked.
      if (wanted.length !== asked.size) {
        return yield* new GitHubIssueOperationError({
          operation: "countIssues",
          detail: "A repository to count is not one of this server's projects.",
        });
      }
      const searches = searchesOf(wanted);
      const hosts = [...new Set(searches.map((search) => search.host))];
      const pinned = yield* pinnedCredentials(hosts);
      const since = DateTime.formatIso(
        DateTime.subtractDuration(yield* DateTime.now, COUNTS_WINDOW),
      ).replace(/\.\d+Z$/u, "Z");
      // One request per host carries every chunk's three searches; one that fails fails the read.
      const totals = yield* Effect.forEach(
        hosts,
        (host) => {
          const chunks = searches
            .filter((search) => search.host === host)
            .map((search) => search.chunk.map((repository) => repository.repository));
          const document = issueCountsGraphQlDocument({ chunks, since });
          if (document === null) {
            return Effect.fail(
              new GitHubIssueOperationError({
                operation: "countIssues",
                detail: `A repository on ${host} has a name GitHub cannot search.`,
              }),
            );
          }
          return pinned(
            host,
            graphqlRead({
              host,
              operation: "countIssues",
              document,
              decode: (raw) =>
                Result.flatMap(decodeIssueCountsJson(raw), (answer) => {
                  const counted = issueCountsOf(chunks.length, answer.data);
                  return counted === null ? Result.fail(answer) : Result.succeed(counted);
                }),
            }),
          );
        },
        { concurrency: SEARCH_CONCURRENCY },
      );
      return {
        open: totals.reduce((sum, host) => sum + host.open, 0),
        filed: totals.reduce((sum, host) => sum + host.filed, 0),
        closed: totals.reduce((sum, host) => sum + host.closed, 0),
      };
    },
    Effect.timeoutOrElse({
      duration: ISSUE_COUNTS_DEADLINE,
      orElse: () =>
        Effect.fail(
          new GitHubIssueOperationError({
            operation: "countIssues",
            detail: "GitHub did not answer the Issue counts in time.",
          }),
        ),
    }),
  );

  /** A user's change to one Issue, through GitHub's REST API. */
  const issueWrite = (
    operation: string,
    input: GitHubIssueRef,
    request: {
      readonly method: "POST" | "PATCH";
      readonly path: string;
      readonly body: Record<string, unknown>;
    },
  ) =>
    requireRepository(input.repository, operation).pipe(
      Effect.andThen(requireHost(input.host, operation)),
      Effect.flatMap((host) =>
        api
          .rest({
            host,
            operation,
            method: request.method,
            path: `repos/${input.repository}/issues/${input.number}${request.path}`,
            body: request.body,
            // A user acting on an Issue is not refused because a background read spent the quota.
            allowReserve: true,
          })
          .pipe(
            Effect.mapError((cause) =>
              failure(operation, cause, `GitHub refused to ${operation} the Issue.`),
            ),
          ),
      ),
      Effect.asVoid,
    );

  const comment: IssueService["Service"]["comment"] = (input) =>
    input.body.trim().length === 0
      ? Effect.fail(
          new GitHubIssueOperationError({ operation: "comment", detail: "The comment is empty." }),
        )
      : issueWrite("comment", input, {
          method: "POST",
          path: "/comments",
          body: { body: input.body },
        });

  const setState: IssueService["Service"]["setState"] = (input) =>
    input.action === "reopen"
      ? issueWrite("reopen", input, { method: "PATCH", path: "", body: { state: "open" } })
      : issueWrite("close", input, {
          method: "PATCH",
          path: "",
          body: {
            state: "closed",
            state_reason: input.action === "close-completed" ? "completed" : "not_planned",
          },
        });

  /**
   * The project's `docs/map.md` at its default branch's head commit, every ref it names, and the
   * repository's open Issues, under one pinned credential. The file is read by commit, so a push
   * between the reads cannot pair one version's parts with another's file.
   */
  const readFeatureMap: IssueService["Service"]["readFeatureMap"] = Effect.fn(
    "IssueService.readFeatureMap",
  )(function* (input) {
    const shells = yield* projects
      .listShells()
      .pipe(
        Effect.mapError((cause) =>
          failure("listProjects", cause, "The project list could not be read."),
        ),
      );
    const shell = shells.find((candidate) => candidate.id === input.projectId);
    const identity =
      shell === undefined
        ? null
        : (shell.repositoryIdentity ??
          (yield* repositoryIdentities
            .resolve(shell.workspaceRoot)
            .pipe(
              Effect.mapError((cause) =>
                failure("readFeatureMap", cause, "The project's repository could not be read."),
              ),
            )));
    const gitHub = identity ? gitHubRepositoryOf(identity) : null;
    if (gitHub === null) {
      return yield* new GitHubIssueOperationError({
        operation: "readFeatureMap",
        detail: "This project has no GitHub repository to read a map from.",
      });
    }
    const { host, repository } = gitHub;
    const { owner, name } = repositoryParts(repository);
    const pinned = yield* pinnedCredentials([host]);
    return yield* pinned(
      host,
      Effect.gen(function* () {
        const headAnswer = yield* graphqlRead({
          host,
          operation: "featureMapHead",
          document: { query: FEATURE_MAP_HEAD_QUERY, variables: { owner, name } },
          decode: decodeFeatureMapHeadJson,
        });
        const head = headAnswer.data.repository?.defaultBranchRef ?? null;
        if (head === null) {
          return yield* new GitHubIssueOperationError({
            operation: "readFeatureMap",
            detail: `${repository} has no default branch GitHub can read.`,
          });
        }
        const location = {
          host,
          repository,
          branch: head.name,
          commit: head.target.oid,
        };
        const fileAnswer = yield* graphqlRead({
          host,
          operation: "featureMapFile",
          document: {
            query: FEATURE_MAP_FILE_QUERY,
            variables: { owner, name, expression: `${head.target.oid}:${FEATURE_MAP_PATH}` },
          },
          decode: decodeFeatureMapFileJson,
        });
        const text = fileAnswer.data.repository?.object?.text ?? null;
        const parsed = text === null ? null : parseFeatureMapFile(text, { host, repository });
        if (parsed === null) {
          return {
            _tag: "NoMap" as const,
            ...location,
            reason: text === null ? ("missing" as const) : ("no-diagram" as const),
            fetchedAt: DateTime.formatIso(yield* DateTime.now),
          };
        }

        const refs = featureMapRefsOf(parsed.parts);
        const facts: Array<FeatureMapRefFact> = [];
        const openIssues: Array<{ number: number; title: string; url: string }> = [];
        let after: string | null = null;
        let issuePages = 0;
        let moreIssues = true;
        // Each request carries the next refs and the next open-Issue page, until both run out.
        for (
          let start = 0;
          start < refs.length || (moreIssues && issuePages < FEATURE_MAP_OPEN_ISSUE_PAGES);
          start += FEATURE_MAP_REFS_PER_READ
        ) {
          const chunk = refs.slice(start, start + FEATURE_MAP_REFS_PER_READ);
          const readIssues = moreIssues && issuePages < FEATURE_MAP_OPEN_ISSUE_PAGES;
          const answer: {
            readonly openIssues: OpenIssuePage | null;
            readonly aliases: Readonly<Record<string, unknown>>;
          } = yield* graphqlRead({
            host,
            operation: "featureMapFacts",
            document: featureMapFactsDocument({
              refs: chunk,
              repository,
              after: readIssues ? after : undefined,
            }),
            decode: (raw) => decodeFeatureMapFactsJson(raw, readIssues),
          });
          facts.push(...featureMapFactsOf(chunk, answer.aliases));
          if (!readIssues) continue;
          issuePages++;
          const page = answer.openIssues;
          for (const issue of page?.nodes ?? []) if (issue !== null) openIssues.push(issue);
          after = page?.pageInfo.endCursor ?? null;
          moreIssues = page?.pageInfo.hasNextPage === true && after !== null;
        }
        return {
          _tag: "Map" as const,
          ...location,
          ...parsed,
          facts,
          openIssues,
          openIssuesPartial: moreIssues,
          fetchedAt: DateTime.formatIso(yield* DateTime.now),
        };
      }),
    );
  });

  return IssueService.of({ list, detail, states, counts, comment, setState, readFeatureMap });
});

export const layer = Layer.effect(IssueService, make);
