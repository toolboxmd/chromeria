import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  type IssueKey,
  type IssueLinkChange,
  type IssueTarget,
  type ThreadGitHubIssueLinkSource,
  gitHubRepositoryOf,
  issueKeyString,
  parseIssueUrl,
} from "@t3tools/contracts/issueLinks";
import {
  type GitHubIssueState,
  type IssueStateEntry,
  ISSUE_STATES_MAX,
} from "@t3tools/contracts/issues";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { visibleThreadPullRequests } from "@t3tools/shared/threadPullRequests";
import type * as AsyncResult from "effect/reactivity/AsyncResult";

export const ISSUE_LINK_SOURCE_LABELS: Record<ThreadGitHubIssueLinkSource, string> = {
  manual: "Linked by you",
  agent: "Linked by the agent",
  started: "Thread started from this Issue",
  branch: "Named by the thread's branch",
  "closing-reference": "Closed by a linked pull request",
};

/**
 * What the user typed into the link field: an Issue URL, `owner/repo#12`, `#12` or `12`. Bare
 * numbers leave the repository to the server, which uses the thread's project.
 */
export function parseIssueReferenceInput(text: string): IssueTarget | null {
  const trimmed = text.trim();
  if (trimmed.length === 0) return null;
  if (/^https?:\/\//iu.test(trimmed)) {
    return parseIssueUrl(trimmed) === null ? null : { url: trimmed };
  }
  const match = /^(?:([\w.-]+\/[\w.-]+))?#?(\d+)$/u.exec(trimmed);
  if (match === null) return null;
  const number = Number(match[2]);
  if (!Number.isSafeInteger(number) || number < 1) return null;
  return match[1] === undefined ? { number } : { repository: match[1], number };
}

/** An Issue as "Start thread" needs it. Title and body are null where only the link is known. */
export interface StartableIssue extends IssueKey {
  readonly url: string;
  readonly title: string | null;
  readonly body: string | null;
}

/** The composer text a thread started from an Issue opens with; the user sends it. */
export function issueStartPrompt(issue: StartableIssue): string {
  const title = issue.title?.trim() ?? "";
  const body = issue.body?.trim() ?? "";
  return [title, issue.url, body].filter((part) => part.length > 0).join("\n\n");
}

interface ProjectCandidate {
  readonly repositoryIdentity?:
    | {
        readonly canonicalKey: string;
        readonly provider?: string | undefined;
        readonly origin?: { readonly canonicalKey: string } | undefined;
      }
    | null
    | undefined;
}

/**
 * Indexes projects by lowercase `host repository` for O(1) Issue lookup. Within each repository,
 * the first project `preferred` accepts wins over earlier non-preferred projects.
 */
export function indexIssueProjects<P extends ProjectCandidate>(
  projects: ReadonlyArray<P>,
  preferred?: (project: P) => boolean,
): ReadonlyMap<string, P> {
  const indexed = new Map<string, P>();
  const preferredKeys = new Set<string>();
  for (const candidate of projects) {
    const repository = gitHubRepositoryOf(candidate.repositoryIdentity);
    if (repository === null) continue;
    const key = `${repository.host} ${repository.repository}`;
    if (preferredKeys.has(key)) continue;
    const isPreferred = preferred !== undefined && preferred(candidate);
    if (isPreferred) {
      indexed.set(key, candidate);
      preferredKeys.add(key);
    } else if (!indexed.has(key)) {
      indexed.set(key, candidate);
    }
  }
  return indexed;
}

/** Looks up the resolved project for an Issue from a pre-indexed project map. */
export function resolveIndexedIssueProject<P extends ProjectCandidate>(
  indexed: ReadonlyMap<string, P>,
  issue: IssueKey,
): { readonly project: P } | { readonly reason: string } {
  const project = indexed.get(`${issue.host.toLowerCase()} ${issue.repository.toLowerCase()}`);
  return project === undefined
    ? { reason: `No project is a checkout of ${issue.repository}. Add one to start a thread.` }
    : { project };
}

/**
 * The first project checked out from the Issue's repository, or why none can start a thread.
 * Projects `preferred` accepts win, e.g. ones on servers that keep Issue links, so the new
 * thread can be linked at once.
 */
export function resolveIssueProject<P extends ProjectCandidate>(
  projects: ReadonlyArray<P>,
  issue: IssueKey,
  preferred?: (project: P) => boolean,
): { readonly project: P } | { readonly reason: string } {
  return resolveIndexedIssueProject(indexIssueProjects(projects, preferred), issue);
}

/**
 * Serializes every thread and descendant field that derives Issue links on the server (branches,
 * visible pull requests, and branch pull requests), so a mounted panel refreshes whenever any
 * derived link input changes.
 */
export function threadIssueLinksDerivationKey(
  thread: {
    readonly branch: string | null;
    readonly pullRequests: ReadonlyArray<ThreadPullRequestLink>;
    readonly branchPullRequest?: { readonly url: string } | null;
  } | null,
  descendants: ReadonlyArray<{
    readonly id: string;
    readonly branch: string | null;
    readonly pullRequests: ReadonlyArray<ThreadPullRequestLink>;
    readonly branchPullRequest?: { readonly url: string } | null;
  }>,
): string | null {
  if (thread === null) return null;
  const pullRequestsOf = (
    pullRequests: ReadonlyArray<ThreadPullRequestLink>,
    branchPullRequest?: { readonly url: string } | null,
  ) => [
    visibleThreadPullRequests(pullRequests).map((link) => [
      link.host,
      link.repository,
      link.number,
      link.snapshot?.updatedAt ?? null,
    ]),
    branchPullRequest?.url ?? null,
  ];
  return JSON.stringify([
    thread.branch,
    pullRequestsOf(thread.pullRequests, thread.branchPullRequest),
    descendants.map((descendant) => [
      descendant.id,
      descendant.branch,
      pullRequestsOf(descendant.pullRequests, descendant.branchPullRequest),
    ]),
  ]);
}

/**
 * Runs a single-flight "Start thread" from an Issue list row, always releasing the lock even if
 * reading the Issue detail or starting the thread rejects.
 */
export async function runStartFromIssueEntry(input: {
  readonly isLocked: () => boolean;
  readonly lock: () => void;
  readonly unlock: () => void;
  readonly readDetail: () => Promise<
    | { readonly _tag: "Success"; readonly value: { readonly body: string | null } }
    | { readonly _tag: string }
  >;
  readonly startFromIssue: (body: string | null) => Promise<unknown>;
}): Promise<boolean> {
  if (input.isLocked()) return false;
  input.lock();
  try {
    const detail = await input.readDetail().catch(() => null);
    const body =
      detail !== null && detail._tag === "Success" && "value" in detail ? detail.value.body : null;
    await input.startFromIssue(body);
    return true;
  } finally {
    input.unlock();
  }
}

/**
 * The server an Issue side panel reads through: the one the link names when it lists Issues,
 * else a server that lists Issues and checks the repository out, one keeping Issue links first.
 * Null when none does, so a shared link never reaches a server without `issues.*`.
 */
export function resolveIssuePanelEnvironment<
  P extends ProjectCandidate & { readonly environmentId: EnvironmentId },
>(
  issue: IssueKey,
  named: EnvironmentId | undefined,
  projects: ReadonlyArray<P>,
  servers: {
    readonly issues: ReadonlyArray<EnvironmentId>;
    readonly issueLinks: ReadonlyArray<EnvironmentId>;
  },
): EnvironmentId | null {
  if (named !== undefined && servers.issues.includes(named)) return named;
  const owner = resolveIssueProject(
    projects.filter((project) => servers.issues.includes(project.environmentId)),
    issue,
    (project) => servers.issueLinks.includes(project.environmentId),
  );
  return "project" in owner ? owner.project.environmentId : null;
}

/**
 * The checkout an Issue's markdown media are fetched through: the Issue's own repository on that
 * server, else any project there, else null.
 */
export function issueMarkdownCwd(
  projects: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly workspaceRoot: string;
    readonly repositoryIdentity?:
      | {
          readonly canonicalKey?: string;
          readonly origin?: { readonly canonicalKey: string } | undefined;
        }
      | null
      | undefined;
  }>,
  environmentId: EnvironmentId,
  issue: IssueKey,
): string | null {
  const onServer = projects.filter((project) => project.environmentId === environmentId);
  const key = `${issue.host}/${issue.repository}`.toLowerCase();
  return (
    onServer.find(
      (project) =>
        // A fork checkout's own repository, as the Issues list names it.
        (
          project.repositoryIdentity?.origin?.canonicalKey ??
          project.repositoryIdentity?.canonicalKey
        )?.toLowerCase() === key,
    )?.workspaceRoot ??
    onServer[0]?.workspaceRoot ??
    null
  );
}

/**
 * Opens a draft in the Issue's project, writes the Issue into its composer and links the draft's
 * thread id at once, so the thread is linked from its first send. Null when nothing opened.
 */
export async function startThreadFromIssue<
  P extends ProjectCandidate,
  O extends { readonly draftId: unknown; readonly threadId: unknown },
>(
  issue: StartableIssue,
  steps: {
    readonly projects: ReadonlyArray<P>;
    readonly preferred?: (project: P) => boolean;
    readonly openDraft: (project: P) => Promise<O | null>;
    readonly writePrompt: (draftId: O["draftId"], prompt: string) => void;
    readonly link: (project: P, threadId: O["threadId"], url: string) => Promise<unknown>;
  },
): Promise<O | null> {
  const target = resolveIssueProject(steps.projects, issue, steps.preferred);
  if (!("project" in target)) return null;
  const opened = await steps.openDraft(target.project);
  if (opened === null) return null;
  steps.writePrompt(opened.draftId, issueStartPrompt(issue));
  await steps.link(target.project, opened.threadId, issue.url);
  return opened;
}

/**
 * Whether any change in a delivered batch names the thread, one of `descendants` (its child
 * threads' ids, read only when needed) or one of the Issue keys.
 */
export function issueLinkChangesMatch(
  batch: ReadonlyArray<IssueLinkChange>,
  target: {
    readonly threadId: string | null;
    readonly issues: ReadonlyArray<string>;
    readonly descendants?: () => ReadonlySet<string>;
  },
): boolean {
  const wanted = new Set(target.issues);
  const direct = batch.some(
    (change) =>
      change.threadId === target.threadId ||
      change.issues.some((issue) => wanted.has(issueKeyString(issue))),
  );
  if (direct || target.descendants === undefined) return direct;
  const descendants = target.descendants();
  return batch.some((change) => descendants.has(change.threadId));
}

/**
 * A linked Issue's state as the links panel shows it: GitHub's own, `pending` before the first
 * read, or `unknown` when the read failed or GitHub returned none (deleted, not visible).
 */
export type LinkedIssueState = GitHubIssueState | "pending" | "unknown";

/** The panel's latest read of its Issues' states. */
export type LinkedIssueStatesRead =
  | { readonly _tag: "pending" }
  | { readonly _tag: "failed" }
  | { readonly _tag: "read"; readonly issues: ReadonlyArray<IssueStateEntry> };

/** The panel's read of one chunk, from its query's result. */
export function linkedIssueStatesReadOf(
  result: AsyncResult.AsyncResult<{ readonly issues: ReadonlyArray<IssueStateEntry> }, unknown>,
): LinkedIssueStatesRead {
  switch (result._tag) {
    case "Initial":
      return { _tag: "pending" };
    case "Failure":
      return { _tag: "failed" };
    case "Success":
      return { _tag: "read", issues: result.value.issues };
  }
}

/** Linked Issues in chunks of at most `ISSUE_STATES_MAX`, the most one `issues.states` read takes. */
export function issueStateChunks<K extends IssueKey>(
  links: ReadonlyArray<K>,
): Array<ReadonlyArray<K>> {
  const chunks: Array<ReadonlyArray<K>> = [];
  for (let start = 0; start < links.length; start += ISSUE_STATES_MAX) {
    chunks.push(links.slice(start, start + ISSUE_STATES_MAX));
  }
  return chunks;
}

/**
 * Each linked Issue's state from the latest read of GitHub, not from link time, so an Issue
 * closed after linking reads closed. `reads[i]` is the read of `issueStateChunks(links)[i]`, so a
 * failed chunk leaves only its own Issues unknown. Keyed by `issueKeyString`.
 */
export function linkedIssueStates(
  links: ReadonlyArray<IssueKey>,
  reads: ReadonlyArray<LinkedIssueStatesRead>,
): ReadonlyMap<string, LinkedIssueState> {
  return new Map(
    issueStateChunks(links).flatMap((chunk, index) => {
      const read = reads[index] ?? { _tag: "pending" };
      const found =
        read._tag === "read"
          ? new Map(read.issues.map((issue) => [issueKeyString(issue), issue.state]))
          : new Map<string, GitHubIssueState | null>();
      return chunk.map((link): [string, LinkedIssueState] => {
        const key = issueKeyString(link);
        if (read._tag !== "read") return [key, read._tag === "failed" ? "unknown" : "pending"];
        return [key, found.get(key) ?? "unknown"];
      });
    }),
  );
}

/**
 * Each Issue GitHub returned in the latest reads, by `issueKeyString`, for the rows' title, author
 * and update time. Issues not read yet, failed or missing are absent.
 */
export function linkedIssueEntries(
  reads: ReadonlyArray<LinkedIssueStatesRead>,
): ReadonlyMap<string, IssueStateEntry> {
  return new Map(
    reads.flatMap((read) =>
      read._tag === "read"
        ? read.issues.flatMap((issue) =>
            issue.state === null ? [] : [[issueKeyString(issue), issue] as const],
          )
        : [],
    ),
  );
}

/** Linked Issues GitHub reports open; pending and unknown ones are not counted. */
export function openLinkedIssueCount(
  links: ReadonlyArray<IssueKey>,
  states: ReadonlyMap<string, LinkedIssueState>,
): number {
  return links.filter((link) => states.get(issueKeyString(link)) === "open").length;
}
