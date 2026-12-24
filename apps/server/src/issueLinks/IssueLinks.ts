import { ownedSqlMutation } from "../mcp/McpRequestReceipts.ts";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type IssueKey,
  type IssueLinkChange,
  IssueLinkError,
  type IssueLinkedThread,
  type IssueTarget,
  type ThreadGitHubIssueLink,
  type ThreadsForIssuesInput,
  type ThreadsForIssuesResult,
  gitHubRepositoryOf,
  issueKeyString,
  issueKeysEqual,
  issueNumberFromBranch,
  issueUrlFor,
  parseIssueUrl,
} from "@t3tools/contracts/issueLinks";
import {
  ThreadLinkedPullRequest,
  ThreadPullRequestLink,
} from "@t3tools/contracts/threadPullRequest";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import {
  normalizeThreadPullRequestKey,
  threadPullRequestsOf,
  visibleThreadPullRequests,
} from "../sourceControl/threadPullRequests.ts";
import * as ClosingReferences from "./closingReferences.ts";
import {
  type DerivedIssueLink,
  type StoredIssueLink,
  type StoredIssueLinkSource,
  combineThreadIssueLinks,
  rollUpDescendantIssueLinks,
} from "./threadIssueLinks.ts";

export type IssueLinkWriteSource = Exclude<StoredIssueLinkSource, "dismissed">;

/**
 * Thread ↔ GitHub Issue links. Stored links live in the fork-owned `fork_thread_issue_links`
 * table, outside upstream migrations and the event log; branch and closing-reference links are
 * derived on every read. Change subscribers hear each stored change with the thread and Issues it
 * touched; clients already see branch and pull request changes on the thread and reread for those.
 */
export class IssueLinks extends Context.Service<
  IssueLinks,
  {
    /** With `includeDescendants`, also the links its child threads hold, marked with the holder. */
    readonly forThread: (
      threadId: ThreadId,
      options?: { readonly includeDescendants?: boolean | undefined },
    ) => Effect.Effect<ReadonlyArray<ThreadGitHubIssueLink>, IssueLinkError>;
    /** Threads for a page of Issues; closing pull requests are the caller's, so no GitHub read. */
    readonly threadsForIssues: (
      input: ThreadsForIssuesInput,
    ) => Effect.Effect<ThreadsForIssuesResult["issues"], IssueLinkError>;
    readonly link: (input: {
      readonly threadId: ThreadId;
      readonly target: IssueTarget;
      readonly source: IssueLinkWriteSource;
    }) => Effect.Effect<
      { readonly link: IssueKey; readonly alreadyLinked: boolean },
      IssueLinkError
    >;
    readonly unlink: (input: {
      readonly threadId: ThreadId;
      readonly issue: IssueKey;
    }) => Effect.Effect<{ readonly wasLinked: boolean }, IssueLinkError>;
    /**
     * Pull requests on `host` linked to threads that link to an Issue there (a stored link, or a
     * task branch naming one), newest link first, each once. The Issues list reads their real
     * state from GitHub, so no last-synced state filters them here.
     */
    readonly pullRequestsOfIssueThreads: (
      host: string,
    ) => Effect.Effect<
      ReadonlyArray<{ readonly repository: string; readonly number: number }>,
      IssueLinkError
    >;
    /** Resolve an agent's or user's target against the thread's project repository. */
    readonly resolveTarget: (
      threadId: ThreadId,
      target: IssueTarget,
    ) => Effect.Effect<IssueKey & { readonly url: string }, IssueLinkError>;
    /** Subscribes at once, so nothing published after this returns is missed. */
    readonly subscribeChanges: Effect.Effect<Stream.Stream<IssueLinkChange>, never, Scope.Scope>;
  }
>()("t3/issueLinks/IssueLinks") {}

interface StoredRow {
  readonly host: string;
  readonly repository: string;
  readonly number: number;
  readonly url: string;
  readonly source: StoredIssueLinkSource;
  readonly linkedAt: string;
}

interface ThreadRow {
  readonly threadId: string;
  readonly projectId: string;
  readonly title: string;
  readonly archivedAt: string | null;
  readonly updatedAt: string;
  readonly branch: string | null;
  readonly pullRequestsJson: string | null;
  readonly linkedPullRequestJson: string | null;
}

const encodeIds = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
const decodePullRequests = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Array(ThreadPullRequestLink)),
);
const decodeLinkedPullRequest = Schema.decodeUnknownOption(
  Schema.fromJsonString(ThreadLinkedPullRequest),
);

/** A thread's pull request keys, normalized and without dismissed stack members. */
function pullRequestKeysOf(
  row: ThreadRow,
): ReadonlyArray<IssueKey & { readonly linkedAt: string }> {
  const links = threadPullRequestsOf({
    ...(row.pullRequestsJson === null
      ? {}
      : { pullRequests: Option.getOrElse(decodePullRequests(row.pullRequestsJson), () => []) }),
    linkedPullRequest:
      row.linkedPullRequestJson === null
        ? null
        : Option.getOrNull(decodeLinkedPullRequest(row.linkedPullRequestJson)),
  });
  return visibleThreadPullRequests(links).map((link) => ({
    ...normalizeThreadPullRequestKey(link),
    linkedAt: link.linkedAt,
  }));
}

const isIssueLinkError = Schema.is(IssueLinkError);

/** Reports storage and projection failures as one `IssueLinkError`, keeping ones already typed. */
const failWith = (detail: string) =>
  Effect.catch((cause: unknown) =>
    isIssueLinkError(cause)
      ? Effect.fail(cause)
      : Effect.logWarning(detail, cause).pipe(
          Effect.andThen(Effect.fail(new IssueLinkError({ detail }))),
        ),
  );

const PRUNE_INTERVAL_MS = 10 * 60_000;
const STALE_LINK_TTL_MS = 7 * 24 * 60 * 60_000;

const normalizeIssueKey = (key: IssueKey): IssueKey => ({
  host: key.host.toLowerCase(),
  repository: key.repository.toLowerCase(),
  number: key.number,
});

function groupBy<A>(items: ReadonlyArray<A>, keyOf: (item: A) => string): Map<string, A[]> {
  const groups = new Map<string, A[]>();
  for (const item of items) {
    const key = keyOf(item);
    groups.set(key, [...(groups.get(key) ?? []), item]);
  }
  return groups;
}

const storedOf = (row: StoredRow): StoredIssueLink => ({
  key: { host: row.host, repository: row.repository, number: row.number },
  url: row.url,
  source: row.source,
  linkedAt: row.linkedAt,
});

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectService.ProjectService;
  const repositoryIdentities = yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
  const closing = yield* ClosingReferences.IssueClosingReferences;
  const pubsub = yield* PubSub.unbounded<IssueLinkChange>();

  yield* sql`
    CREATE TABLE IF NOT EXISTS fork_thread_issue_links (
      thread_id TEXT NOT NULL,
      host TEXT NOT NULL,
      repository TEXT NOT NULL,
      number INTEGER NOT NULL,
      url TEXT NOT NULL,
      source TEXT NOT NULL,
      linked_at TEXT NOT NULL,
      PRIMARY KEY (thread_id, host, repository, number)
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_fork_thread_issue_links_issue
    ON fork_thread_issue_links(host, repository, number)
  `;

  const storedForThread = (threadId: ThreadId) =>
    sql<StoredRow>`
      SELECT host, repository, number, url, source, linked_at AS "linkedAt"
      FROM fork_thread_issue_links
      WHERE thread_id = ${threadId}
    `.pipe(Effect.map((rows) => rows.map(storedOf)));

  // Match the recursive CTE's text affinity so SQLite seeks the parent index at each step.
  const parentId = sql`CAST(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.parentThreadId') END AS TEXT)`;
  const subagent = sql`(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.lineage.relationshipToParent') END) = 'subagent'`;
  const taskBranch = sql`(CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.branch') END) GLOB '*/[0-9]*-*'`;
  // Migration 064 canonicalizes legacy links. Match the partial index in migration 124.
  const hasPullRequest = sql`(CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.pullRequests[0]') END) IS NOT NULL`;
  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_fork_issue_subagents
    ON orchestration_v2_projection_threads(${parentId}) WHERE ${subagent}
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_fork_issue_branches
    ON orchestration_v2_projection_threads(project_id, thread_id)
    WHERE deleted_at IS NULL AND ${taskBranch}
  `;

  const threadRows = sql<ThreadRow>`
    SELECT thread_id AS "threadId", project_id AS "projectId", title,
      archived_at AS "archivedAt", updated_at AS "updatedAt",
      json_extract(payload_json, '$.branch') AS branch,
      json_extract(payload_json, '$.pullRequests') AS "pullRequestsJson",
      json_extract(payload_json, '$.linkedPullRequest') AS "linkedPullRequestJson"
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL
  `;
  const pullRequestThreads = sql<ThreadRow>`${threadRows} AND ${hasPullRequest}`;

  /** Each active project's GitHub repository (a fork checkout's own), by project id. */
  const projectRepositories = projects.listShells().pipe(
    Effect.flatMap((shells) =>
      Effect.forEach(
        shells,
        (project) =>
          Effect.gen(function* () {
            const identity =
              project.repositoryIdentity ??
              (yield* repositoryIdentities
                .resolve(project.workspaceRoot)
                .pipe(Effect.orElseSucceed(() => null)));
            return [project.id as string, gitHubRepositoryOf(identity)] as const;
          }),
        { concurrency: 16 },
      ),
    ),
    Effect.map((entries) => new Map(entries)),
  );

  const projectContext = Effect.fn("IssueLinks.projectContext")(function* (threadId: ThreadId) {
    const thread = yield* orchestrator.getThreadShell(threadId);
    if (thread === null) return null;
    const project = Option.getOrNull(yield* projects.getShell(thread.projectId));
    const identity =
      project === null
        ? null
        : (project.repositoryIdentity ??
          (yield* repositoryIdentities.resolve(project.workspaceRoot)));
    return {
      thread,
      project,
      repository: gitHubRepositoryOf(identity),
    };
  });

  /**
   * Stored and branch links of the thread's descendants, in spawn order. Closing references are
   * left out: they need a GitHub read per pull request, and the panel lists those pull requests.
   */
  const descendantLinks = Effect.fn("IssueLinks.descendantLinks")(function* (threadId: ThreadId) {
    // Deleted threads still connect living descendants to their ancestors, as in Stop traversal.
    const descendants = yield* sql<ThreadRow>`
      WITH RECURSIVE tree(id) AS (
        SELECT ${threadId}
        UNION
        SELECT thread_id FROM tree JOIN orchestration_v2_projection_threads
          ON ${parentId} = tree.id
        WHERE ${subagent}
      )
      ${threadRows} AND thread_id IN (SELECT id FROM tree) AND thread_id != ${threadId}
      ORDER BY created_at, thread_id
    `;
    if (descendants.length === 0) return [];
    const storedRows = yield* sql<StoredRow & { readonly threadId: string }>`
      SELECT thread_id AS "threadId", host, repository, number, url, source,
        linked_at AS "linkedAt"
      FROM fork_thread_issue_links
      WHERE ${sql.in(
        "thread_id",
        descendants.map((row) => row.threadId),
      )}
    `;
    const storedByThread = groupBy(storedRows, (row) => row.threadId);
    const repositories = yield* projectRepositories;
    return descendants.map((row) => {
      const repository = repositories.get(row.projectId) ?? null;
      const branchIssue = issueNumberFromBranch(row.branch);
      const derived: DerivedIssueLink[] =
        repository !== null && branchIssue !== null
          ? [{ key: { ...repository, number: branchIssue }, source: "branch" }]
          : [];
      const stored = (storedByThread.get(row.threadId) ?? []).map(storedOf);
      return {
        threadId: row.threadId as ThreadId,
        links: combineThreadIssueLinks(stored, derived),
      };
    });
  });

  const forThread = Effect.fn("IssueLinks.forThread")(function* (
    threadId: ThreadId,
    options?: { readonly includeDescendants?: boolean | undefined },
  ) {
    const context = yield* projectContext(threadId);
    if (context === null) {
      return yield* new IssueLinkError({ detail: `Thread ${threadId} was not found.` });
    }
    const stored = yield* storedForThread(threadId);
    const derived: DerivedIssueLink[] = [];
    const { repository, thread } = context;
    const branchIssue = issueNumberFromBranch(thread.branch);
    if (repository !== null && branchIssue !== null) {
      derived.push({ key: { ...repository, number: branchIssue }, source: "branch" });
    }
    if (repository !== null) {
      const pullRequests = visibleThreadPullRequests(threadPullRequestsOf(thread)).filter(
        (link) => normalizeThreadPullRequestKey(link).host === repository.host,
      );
      const closed = yield* Effect.forEach(
        pullRequests,
        (link) =>
          closing.issuesClosedBy({
            pullRequest: normalizeThreadPullRequestKey(link),
            version: link.snapshot?.updatedAt ?? null,
          }),
        { concurrency: 4 },
      );
      for (const key of closed.flat()) derived.push({ key, source: "closing-reference" });
    }
    const own = combineThreadIssueLinks(stored, derived);
    if (options?.includeDescendants !== true) return own;
    return rollUpDescendantIssueLinks(
      own,
      stored.filter((link) => link.source === "dismissed").map((link) => link.key),
      yield* descendantLinks(threadId),
    );
  }, failWith("Could not read the thread's Issue links."));

  // Pruned on read, at most every ten minutes: rows of threads deleted over a week ago, and of
  // drafts never sent within a week. Recent deletions stay: a first send whose bootstrap fails
  // deletes its thread, and the retry creates the same id again.
  const lastPruneAt = yield* Ref.make(0);
  const pruneIfDue = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const due = yield* Ref.modify(lastPruneAt, (last) =>
      now - last >= PRUNE_INTERVAL_MS ? [true, now] : [false, last],
    );
    if (!due) return;
    const cutoff = DateTime.formatIso(DateTime.makeUnsafe(now - STALE_LINK_TTL_MS));
    yield* sql`
      DELETE FROM fork_thread_issue_links
      WHERE EXISTS (
        SELECT 1 FROM orchestration_v2_projection_threads t
        WHERE t.thread_id = fork_thread_issue_links.thread_id AND t.deleted_at < ${cutoff}
      ) OR (linked_at < ${cutoff} AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_threads t
        WHERE t.thread_id = fork_thread_issue_links.thread_id
      ))
    `;
  });

  const threadsForIssues = Effect.fn("IssueLinks.threadsForIssues")(function* (
    input: ThreadsForIssuesInput,
  ) {
    yield* pruneIfDue;
    const issues = input.issues.map((issue) => ({
      key: normalizeIssueKey(issue),
      closingPullRequests: issue.closingPullRequests.map((pullRequest) => ({
        repository: pullRequest.repository.toLowerCase(),
        number: pullRequest.number,
      })),
    }));
    type Linked = { row: ThreadRow; stored: StoredIssueLink[]; derived: DerivedIssueLink[] };
    const byIssue = new Map<string, Map<string, Linked>>(
      issues.map(({ key }) => [issueKeyString(key), new Map()]),
    );
    const entry = (issue: IssueKey, row: ThreadRow) => {
      const threads = byIssue.get(issueKeyString(issue));
      if (threads === undefined) return null;
      const existing = threads.get(row.threadId);
      if (existing !== undefined) return existing;
      const created: Linked = { row, stored: [], derived: [] };
      threads.set(row.threadId, created);
      return created;
    };

    const storedByThread = new Map<string, StoredIssueLink[]>();

    const repositories = groupBy(issues, ({ key }) => `${key.host}\0${key.repository}`);
    for (const group of repositories.values()) {
      const { host, repository } = group[0]!.key;
      const numbers = group.map(({ key }) => key.number);
      const storedRows = yield* sql<StoredRow & { readonly threadId: string }>`
        SELECT thread_id AS "threadId", host, repository, number, url, source,
          linked_at AS "linkedAt"
        FROM fork_thread_issue_links
        WHERE host = ${host} AND repository = ${repository} AND ${sql.in("number", numbers)}
      `;
      for (const stored of storedRows) {
        const links = storedByThread.get(stored.threadId) ?? [];
        links.push(storedOf(stored));
        storedByThread.set(stored.threadId, links);
      }
    }

    const repositoryProjects = new Map<string, { host: string; repository: string }>();
    for (const [projectId, repository] of yield* projectRepositories) {
      if (repository !== null && repositories.has(`${repository.host}\0${repository.repository}`)) {
        repositoryProjects.set(projectId, repository);
      }
    }
    const pullRequestsByThread = new Map<string, ReadonlyArray<IssueKey>>();
    const closingByPullRequest = groupBy(
      issues.flatMap(({ key, closingPullRequests }) =>
        closingPullRequests.map((pullRequest) => ({ issue: key, host: key.host, ...pullRequest })),
      ),
      (pullRequest) => `${pullRequest.host}/${pullRequest.repository}#${pullRequest.number}`,
    );
    const threads = yield* sql<ThreadRow>`
      ${threadRows} AND thread_id IN (
        SELECT value FROM json_each(${encodeIds([...storedByThread.keys()])})
        UNION ALL
        SELECT thread_id FROM orchestration_v2_projection_threads
        WHERE deleted_at IS NULL AND ${taskBranch}
          AND project_id IN (SELECT value FROM json_each(${encodeIds([...repositoryProjects.keys()])}))
        ${
          closingByPullRequest.size === 0
            ? sql``
            : sql`
          UNION ALL
          SELECT thread_id FROM orchestration_v2_projection_threads
          WHERE deleted_at IS NULL AND ${hasPullRequest}
        `
        }
      )
    `;
    for (const row of threads) {
      for (const stored of storedByThread.get(row.threadId) ?? []) {
        entry(stored.key, row)?.stored.push(stored);
      }
      const project = repositoryProjects.get(row.projectId);
      const number = project === undefined ? null : issueNumberFromBranch(row.branch);
      if (project !== undefined && number !== null) {
        const key = { host: project.host, repository: project.repository, number };
        entry(key, row)?.derived.push({ key, source: "branch" });
      }
      const pullRequests = pullRequestKeysOf(row);
      pullRequestsByThread.set(row.threadId, pullRequests);
      for (const pullRequest of pullRequests) {
        const closed = closingByPullRequest.get(
          `${pullRequest.host}/${pullRequest.repository}#${pullRequest.number}`,
        );
        for (const { issue } of closed ?? []) {
          entry(issue, row)?.derived.push({ key: issue, source: "closing-reference" });
        }
      }
    }

    return issues.map(({ key }) => ({
      ...key,
      threads: [...(byIssue.get(issueKeyString(key))?.values() ?? [])]
        .toSorted(
          (left, right) =>
            right.row.updatedAt.localeCompare(left.row.updatedAt) ||
            left.row.threadId.localeCompare(right.row.threadId),
        )
        .flatMap(({ row, stored, derived }): IssueLinkedThread[] => {
          const [link] = combineThreadIssueLinks(stored, derived);
          // Each linked thread's own pull requests: a component PR into a non-default branch makes
          // no closing reference, so the Issue's status reaches it only through the thread.
          return link === undefined
            ? []
            : [
                {
                  id: row.threadId as IssueLinkedThread["id"],
                  projectId: row.projectId as IssueLinkedThread["projectId"],
                  title: row.title,
                  archivedAt: row.archivedAt,
                  sources: link.sources,
                  pullRequests: (pullRequestsByThread.get(row.threadId) ?? []).map(
                    ({ host, repository, number }) => ({ host, repository, number }),
                  ),
                },
              ];
        }),
    }));
  }, failWith("Could not read the Issues' linked threads."));

  const pullRequestsOfIssueThreads = Effect.fn("IssueLinks.pullRequestsOfIssueThreads")(function* (
    host: string,
  ) {
    const normalizedHost = host.toLowerCase();
    const storedThreads = new Set(
      (yield* sql<{ readonly threadId: string }>`
        SELECT DISTINCT thread_id AS "threadId"
        FROM fork_thread_issue_links
        WHERE host = ${normalizedHost} AND source != 'dismissed'
      `).map((row) => row.threadId),
    );
    const candidates = (yield* pullRequestThreads).flatMap((row) =>
      storedThreads.has(row.threadId) || issueNumberFromBranch(row.branch) !== null
        ? pullRequestKeysOf(row).filter((pullRequest) => pullRequest.host === normalizedHost)
        : [],
    );
    const seen = new Set<string>();
    return candidates
      .toSorted(
        (left, right) =>
          right.linkedAt.localeCompare(left.linkedAt) ||
          left.repository.localeCompare(right.repository) ||
          left.number - right.number,
      )
      .flatMap(({ repository, number }) => {
        const key = `${repository}#${number}`;
        if (seen.has(key)) return [];
        seen.add(key);
        return [{ repository, number }];
      });
  }, failWith("Could not read the pull requests of Issue threads."));

  const resolveTarget = Effect.fn("IssueLinks.resolveTarget")(function* (
    threadId: ThreadId,
    target: IssueTarget,
  ) {
    if (target.url !== undefined) {
      const key = parseIssueUrl(target.url);
      if (key === null) {
        return yield* new IssueLinkError({
          detail: "This is not a GitHub Issue URL. Pass repository and number instead.",
        });
      }
      return { ...key, url: issueUrlFor(key) };
    }
    if (target.number === undefined) {
      return yield* new IssueLinkError({ detail: "Pass either url, or number." });
    }
    const context =
      target.repository === undefined || target.host === undefined
        ? yield* projectContext(threadId)
        : undefined;
    const repository = target.repository?.toLowerCase() ?? context?.repository?.repository;
    const host = target.host?.toLowerCase() ?? context?.repository?.host ?? "github.com";
    if (repository === undefined || !repository.includes("/")) {
      return yield* new IssueLinkError({
        detail: "This thread's project has no GitHub repository. Pass repository or url.",
      });
    }
    const key = { host, repository, number: target.number };
    return { ...key, url: issueUrlFor(key) };
  }, failWith("Could not read the thread's project."));

  const notify = (threadId: ThreadId, issues: ReadonlyArray<IssueKey>) =>
    PubSub.publish(pubsub, { threadId, issues }).pipe(Effect.asVoid);

  /** The thread's visible links; a thread not created yet (a draft) has only stored ones. */
  const currentLinks = (threadId: ThreadId) =>
    forThread(threadId).pipe(
      Effect.catchTags({
        IssueLinkError: () =>
          storedForThread(threadId).pipe(
            Effect.map((stored) => combineThreadIssueLinks(stored, [])),
          ),
      }),
    );

  const link = Effect.fn("IssueLinks.link")(function* (input: {
    readonly threadId: ThreadId;
    readonly target: IssueTarget;
    readonly source: IssueLinkWriteSource;
  }) {
    const target = yield* resolveTarget(input.threadId, input.target);
    return yield* ownedSqlMutation(
      Effect.gen(function* () {
        const { url, ...key } = target;
        const touched: IssueKey[] = [];
        if (input.source === "started") {
          // A draft starts from one Issue. A reused draft drops the Issue it was started from before.
          const previous = yield* sql<StoredRow>`
        DELETE FROM fork_thread_issue_links
        WHERE thread_id = ${input.threadId} AND source = 'started'
          AND NOT (host = ${key.host} AND repository = ${key.repository} AND number = ${key.number})
        RETURNING host, repository, number, url, source, linked_at AS "linkedAt"
      `;
          touched.push(...previous.map((row) => storedOf(row).key));
        }
        const alreadyLinked = (yield* currentLinks(input.threadId)).some((current) =>
          issueKeysEqual(current, key),
        );
        if (!alreadyLinked) {
          const linkedAt = DateTime.formatIso(yield* DateTime.now);
          yield* sql`
        INSERT OR REPLACE INTO fork_thread_issue_links
          (thread_id, host, repository, number, url, source, linked_at)
        VALUES (${input.threadId}, ${key.host}, ${key.repository}, ${key.number},
          ${url}, ${input.source}, ${linkedAt})
      `;
          touched.push(key);
        }
        if (touched.length > 0) yield* notify(input.threadId, touched);
        return { link: key, alreadyLinked };
      }),
    );
  }, failWith("Could not link the Issue."));

  const unlink = Effect.fn("IssueLinks.unlink")(function* (input: {
    readonly threadId: ThreadId;
    readonly issue: IssueKey;
  }) {
    const issue = normalizeIssueKey(input.issue);
    return yield* ownedSqlMutation(
      Effect.gen(function* () {
        const wasLinked = (yield* currentLinks(input.threadId)).some((current) =>
          issueKeysEqual(current, issue),
        );
        // Always a tombstone, not a delete, and written even when nothing looked linked: a branch or
        // closing reference (possibly unreadable right now) would otherwise put the link back.
        const linkedAt = DateTime.formatIso(yield* DateTime.now);
        yield* sql`
      INSERT OR REPLACE INTO fork_thread_issue_links
        (thread_id, host, repository, number, url, source, linked_at)
      VALUES (${input.threadId}, ${issue.host}, ${issue.repository}, ${issue.number},
        ${issueUrlFor(issue)}, 'dismissed', ${linkedAt})
    `;
        yield* notify(input.threadId, [issue]);
        return { wasLinked };
      }),
    );
  }, failWith("Could not unlink the Issue."));

  return IssueLinks.of({
    forThread,
    threadsForIssues,
    link,
    unlink,
    pullRequestsOfIssueThreads,
    resolveTarget,
    subscribeChanges: PubSub.subscribe(pubsub).pipe(Effect.map(Stream.fromSubscription)),
  });
});

export const layer = Layer.effect(IssueLinks, make);

export const layerLive = layer.pipe(Layer.provide(ClosingReferences.layer));
