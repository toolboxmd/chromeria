import {
  isOrchestrationV2WorkActive,
  NodeId,
  type OrchestrationV2RemoteTaskChild,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import {
  pendingBackgroundTurnItems,
  pullRequestWatchTaskId,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { runGroupMembers } from "@t3tools/shared/runGroups";
import {
  comesAfter,
  failureReports,
  isFailureReported,
  type ThreadSequence,
} from "@t3tools/shared/promachosFailures";
import { statusLineFromToolItem, type StatusLine } from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import { mFallback, msg, plural, part, type M } from "gt-i18n";

import type { ThreadStructure, ThreadStructureTurnItem } from "../state/models.ts";
import type { PendingBackgroundWorkItem } from "../state/threadExecution.ts";
import type { PromachosNotice } from "./items.ts";
import { formatSubagentDisplayTitle } from "../state/subagentDisplay.ts";
import { subagentChildTarget, type SubagentChildTarget } from "../state/threadRelationships.ts";

/**
 * Fork (promachos-mode): what a Promachos chat is working on, as one live line, and the red line
 * each failed delegated task leaves until the Promachos reports it.
 */

type JobsSource = Pick<ThreadStructure, "turnItems" | "runs" | "subagents" | "providerThreads"> & {
  readonly thread: Pick<ThreadStructure["thread"], "pullRequests" | "activeProviderThreadId">;
};

export type PromachosJobKind = "task" | "run_group" | "pull_request" | "background";

export interface PromachosJob {
  /** The id a status line names: a task id, Run group id or pull request URL; else the task id. */
  readonly id: string;
  readonly kind: PromachosJobKind;
  readonly title: string;
  /** Members still running and all members, for a Run group. */
  readonly members?: { readonly running: number; readonly total: number };
  /** The newest status line naming this job. */
  readonly statusLine: StatusLine | null;
  /** The work only a person can finish, such as a sign-in link. */
  readonly needsUser: boolean;
  /** The pending task ids Stop ends for this job. */
  readonly stopTaskIds: ReadonlyArray<string>;
  /** The tasks a person can open: the task, or every Run group member, with its child thread. */
  readonly tasks: ReadonlyArray<PromachosJobTask>;
}

export interface PromachosJobTask {
  readonly id: string;
  /** Where the task runs, for a task with no record here, such as a provider's own subagent. */
  readonly child: SubagentChildTarget | null;
}

const LIVE_RUN_STATUSES = new Set(["preparing", "starting", "running"]);

function epochMillis(value: DateTime.DateTime | null | undefined): number {
  return value == null ? Number.NEGATIVE_INFINITY : DateTime.toEpochMillis(value);
}

interface PostedStatusLine {
  readonly line: StatusLine;
  readonly atMs: number;
}

/** Status lines the agent posted, oldest first. */
function postedStatusLines(
  turnItems: ReadonlyArray<ThreadStructureTurnItem>,
): ReadonlyArray<PostedStatusLine> {
  const posted: PostedStatusLine[] = [];
  for (const item of turnItems) {
    if (item.type !== "dynamic_tool" || item.status !== "completed") continue;
    const line = statusLineFromToolItem(item);
    if (line === undefined) continue;
    posted.push({ line, atMs: epochMillis(item.completedAt ?? item.updatedAt) });
  }
  return posted.sort((left, right) => left.atMs - right.atMs);
}

function newestStatusLine(
  posted: ReadonlyArray<PostedStatusLine>,
  ids: ReadonlySet<string>,
): StatusLine | null {
  return posted.findLast((entry) => entry.line.job && ids.has(entry.line.job.id))?.line ?? null;
}

function taskTitle(task: Pick<OrchestrationV2Subagent, "title" | "prompt">): string {
  return formatSubagentDisplayTitle((task.title ?? task.prompt).replace(/\s+/gu, " ").trim());
}

/**
 * Every job the thread runs now, whether or not its own run is live: delegated tasks (a Run group
 * as one job), background commands and tools of settled runs, provider background tasks such as
 * a sign-in waiting on the user, and watched pull requests. Empty when nothing runs.
 */
export function promachosJobs(
  source: JobsSource,
  resolve: M = mFallback,
): ReadonlyArray<PromachosJob> {
  const posted = postedStatusLines(source.turnItems);
  const liveRunIds = new Set(
    source.runs.filter((run) => LIVE_RUN_STATUSES.has(run.status)).map((run) => String(run.id)),
  );
  const subagentsById = new Map(source.subagents.map((task) => [String(task.id), task]));
  const jobs: PromachosJob[] = [];
  const claimed = new Set<string>();

  const activeTasks = new Map<string, OrchestrationV2Subagent>();
  for (const task of source.subagents) {
    if (task.origin === "app_owned" && isOrchestrationV2WorkActive(task.status)) {
      activeTasks.set(String(task.id), task);
    }
  }
  const backgroundItems = pendingBackgroundTurnItems({
    turnItems: source.turnItems,
    runs: source.runs,
  });
  for (const item of backgroundItems) {
    if (item.type !== "subagent" || item.origin !== "app_owned") continue;
    const task = subagentsById.get(String(item.subagentId));
    if (task !== undefined) activeTasks.set(String(task.id), task);
  }

  const groups = new Set<string>();
  for (const task of activeTasks.values()) {
    if (task.runGroupId !== undefined) {
      if (groups.has(task.runGroupId)) continue;
      groups.add(task.runGroupId);
      const members = runGroupMembers(source.subagents, task.runGroupId);
      const running = members.filter((member) => activeTasks.has(String(member.id)));
      for (const member of members) claimed.add(String(member.id));
      jobs.push({
        id: task.runGroupId,
        kind: "run_group",
        title: taskTitle(task),
        members: { running: running.length, total: members.length },
        statusLine: newestStatusLine(
          posted,
          new Set([task.runGroupId, ...members.map((member) => String(member.id))]),
        ),
        needsUser: false,
        stopTaskIds: running.map((member) => String(member.id)),
        tasks: members.map((member) => ({
          id: String(member.id),
          child: subagentChildTarget(member),
        })),
      });
      continue;
    }
    claimed.add(String(task.id));
    jobs.push({
      id: String(task.id),
      kind: "task",
      title: taskTitle(task),
      statusLine: newestStatusLine(posted, new Set([String(task.id)])),
      needsUser: false,
      stopTaskIds: [String(task.id)],
      tasks: [{ id: String(task.id), child: subagentChildTarget(task) }],
    });
  }

  const pushBackground = (
    taskId: string,
    title: string,
    needsUser: boolean,
    child?: SubagentChildTarget | null,
  ) => {
    if (claimed.has(taskId)) return;
    claimed.add(taskId);
    jobs.push({
      id: taskId,
      kind: child === undefined ? "background" : "task",
      title: child === undefined ? title : formatSubagentDisplayTitle(title),
      statusLine: null,
      needsUser,
      stopTaskIds: [taskId],
      tasks: child === undefined ? [] : [{ id: taskId, child }],
    });
  };

  const providerThreads =
    source.thread.activeProviderThreadId == null
      ? source.providerThreads
      : source.providerThreads.filter(
          (thread) => thread.id === source.thread.activeProviderThreadId,
        );
  for (const thread of providerThreads) {
    for (const task of thread.pendingBackgroundTasks ?? []) {
      // A provider's own subagent shows through its turn item, which names the child.
      if (task.kind === "subagent" && subagentsById.has(task.taskId)) continue;
      pushBackground(
        task.taskId,
        task.description?.trim() || task.command?.trim() || task.kind,
        task.needsUserAction === true,
        task.kind !== "subagent"
          ? undefined
          : task.childThreadId === undefined
            ? null
            : { threadId: task.childThreadId, environmentId: task.childEnvironmentId ?? null },
      );
    }
  }

  for (const item of backgroundItems) {
    if (item.type === "subagent" && item.origin === "app_owned") continue;
    // A live run's tool calls are its foreground steps; its commands may already run in the
    // background, and nothing on the item tells them apart, so commands always count.
    if (item.type === "dynamic_tool" && item.runId !== null && liveRunIds.has(String(item.runId))) {
      continue;
    }
    const taskId =
      item.type === "subagent" && item.subagentId
        ? String(item.subagentId)
        : item.nativeItemRef?.nativeId || String(item.id);
    const title =
      item.title?.trim() ||
      (item.type === "command_execution" && typeof item.input === "string"
        ? item.input.trim()
        : item.type === "dynamic_tool"
          ? item.toolName
          : item.type === "subagent"
            ? item.prompt.trim()
            : "") ||
      item.type;
    // A provider's own subagent keeps its child thread, so it opens as its task row does.
    pushBackground(
      taskId,
      title,
      false,
      item.type === "subagent" ? subagentChildTarget(item) : undefined,
    );
  }

  for (const link of source.thread.pullRequests ?? []) {
    if (link.watch === undefined || link.source === "stack-dismissed") continue;
    jobs.push({
      id: link.url,
      kind: "pull_request",
      title: resolve(msg`Pull request #${{ number: link.number }}`),
      statusLine: newestStatusLine(posted, new Set([link.url])),
      needsUser: false,
      stopTaskIds: [pullRequestWatchTaskId(link)],
      tasks: [],
    });
  }
  // Work only a person can finish leads, so a collapsed line never hides it.
  return [...jobs.filter((job) => job.needsUser), ...jobs.filter((job) => !job.needsUser)];
}

/** The pending tasks the live line's Stop ends, in the shape the Stop request tracks. */
export function promachosJobStopTasks(
  jobs: ReadonlyArray<PromachosJob>,
): ReadonlyArray<{ readonly taskId: string }> {
  return jobs.flatMap((job) => job.stopTaskIds.map((taskId) => ({ taskId })));
}

/**
 * The jobs as rows of the background-work list: one row per delegated task, so each opens its
 * child as it does elsewhere, and one row for any other job.
 */
export function promachosJobItems(
  jobs: ReadonlyArray<PromachosJob>,
  subagents: ReadonlyArray<OrchestrationV2Subagent>,
  resolve: M = mFallback,
): ReadonlyArray<PendingBackgroundWorkItem> {
  return jobs.flatMap((job): ReadonlyArray<PendingBackgroundWorkItem> => {
    const label = promachosJobLabel(job, resolve);
    if (job.tasks.length === 0) {
      return [
        {
          taskId: job.id,
          kind: job.kind === "pull_request" ? "monitor" : "background_task",
          label,
          childThreadId: undefined,
          childEnvironmentId: undefined,
        },
      ];
    }
    return job.tasks.map(({ id, child }) => {
      const task = subagents.find((candidate) => candidate.id === id);
      const target = task === undefined ? child : (subagentChildTarget(task) ?? child);
      return {
        taskId: id,
        kind: "subagent",
        label: job.tasks.length === 1 ? label : `${label} · ${task?.model ?? id}`,
        childThreadId: target?.threadId,
        childEnvironmentId: target?.environmentId ?? undefined,
      };
    });
  });
}

/** "Working on N things", the live line's title. */
export function promachosJobsTitle(count: number, resolve: M = mFallback): string {
  return resolve(
    msg`${plural(
      { count },
      {
        one: part`Working on ${{ count }} thing`,
        other: part`Working on ${{ count }} things`,
      },
    )}`,
  );
}

/** One job as the live line lists it: its title, then its newest status line or member count. */
export function promachosJobLabel(job: PromachosJob, resolve: M = mFallback): string {
  const detail =
    job.statusLine?.text.replace(/\s+/gu, " ").trim() ||
    (job.members === undefined
      ? job.needsUser
        ? resolve(msg("needs you"))
        : null
      : resolve(
          msg`${{ running: job.members.running }} of ${{ total: job.members.total }} running`,
        ));
  return detail ? `${job.title}: ${detail}` : job.title;
}

export type PromachosFailureKind = "task" | "pull_request" | "command";

/**
 * One failure, the only thing a red line is drawn from: a task's failed run (recorded by the
 * server), a set of checks failing on a pull request head, or a background command that failed.
 * Its id stays the same however often the chat is read; `at` places it in the thread's order.
 */
export interface PromachosFailureOccurrence {
  readonly id: string;
  readonly kind: PromachosFailureKind;
  readonly failedAt: string;
  readonly at: ThreadSequence;
  /** The jobs a status line names to report it; null for a command, which any later line reports. */
  readonly jobIds: ReadonlyArray<string> | null;
  readonly title: string;
  readonly taskId: string | null;
  readonly open: SubagentChildTarget | null;
  readonly remoteChild: OrchestrationV2RemoteTaskChild | undefined;
}

type FailureSource = Pick<ThreadStructure, "turnItems" | "subagents" | "runs"> &
  Partial<Pick<ThreadStructure, "visibleTurnItems">> & {
    readonly thread?: Pick<ThreadStructure["thread"], "pullRequests">;
  };

type FailureTask = Pick<
  OrchestrationV2Subagent,
  "title" | "prompt" | "childThreadId" | "remoteChild" | "status" | "completedAt" | "failures"
> & {
  readonly id: string;
  readonly threadId: string;
  readonly runGroupId?: string | undefined;
  readonly updatedAt?: DateTime.Utc;
};

interface ShownItem {
  readonly item: ThreadStructureTurnItem;
  /** False for a row a fork shows from its source. */
  readonly own: boolean;
}

/** The thread's own and inherited items once each: a fork shows its source's rows too. */
function shownItems(source: FailureSource): ReadonlyArray<ShownItem> {
  const byId = new Map<string, ShownItem>();
  for (const item of source.turnItems) byId.set(String(item.id), { item, own: true });
  for (const visible of source.visibleTurnItems ?? []) {
    if (!byId.has(String(visible.item.id))) {
      byId.set(String(visible.item.id), { item: visible.item, own: false });
    }
  }
  return [...byId.values()];
}

function taskOccurrences(
  task: FailureTask,
  own: boolean,
  /** Where an unstamped failure sits: just after the task's row. */
  rowOrdinal: number,
): ReadonlyArray<PromachosFailureOccurrence> {
  const occurrence = (
    id: string,
    failedAt: string,
    ordinal: number,
    runGroupId: string | undefined,
  ): PromachosFailureOccurrence => ({
    id: `task:${task.id}:${id}`,
    kind: "task",
    failedAt,
    at: { threadId: task.threadId, ordinal, own },
    jobIds: [task.id, ...(runGroupId === undefined ? [] : [runGroupId])],
    title: taskTitle(task),
    taskId: task.id,
    open: subagentChildTarget(task),
    remoteChild: task.remoteChild,
  });
  if (task.failures !== undefined) {
    return task.failures.map((failure) =>
      occurrence(
        failure.runId,
        failure.completedAt,
        failure.ordinal ?? rowOrdinal + 1,
        failure.runGroupId ?? task.runGroupId,
      ),
    );
  }
  const occurrences: PromachosFailureOccurrence[] = [];
  // Before `failures`, and for a provider's own subagent, a failure is only the task's status.
  if (task.status === "failed" && task.completedAt !== null) {
    const failedAt = DateTime.formatIso(task.completedAt);
    occurrences.push(occurrence(`at:${failedAt}`, failedAt, rowOrdinal + 1, task.runGroupId));
  }
  // A remote follow-up failure from before `failures` lives only in its latest result.
  const latest = task.remoteChild?.latestResult;
  if (
    task.updatedAt !== undefined &&
    latest?.status === "failed" &&
    latest.runId !== task.remoteChild?.originalResult?.runId
  ) {
    occurrences.push(
      occurrence(latest.runId, DateTime.formatIso(task.updatedAt), rowOrdinal + 1, task.runGroupId),
    );
  }
  return occurrences;
}

function pullRequestUrl(
  source: FailureSource,
  stamp: { readonly host: string; readonly repository: string; readonly number: number },
): string {
  return (
    (source.thread?.pullRequests ?? []).find(
      (link) =>
        link.host === stamp.host &&
        link.repository === stamp.repository &&
        link.number === stamp.number,
    )?.url ?? `https://${stamp.host}/${stamp.repository}/pull/${stamp.number}`
  );
}

const LIVE_OR_QUEUED_RUN = new Set(["queued", "preparing", "starting", "running", "waiting"]);

/**
 * A command that failed in the background: a monitor, one its provider wakes the agent for, or one
 * that ended after its run had already ended.
 */
function failedInBackground(
  item: Extract<ThreadStructureTurnItem, { readonly type: "command_execution" }>,
  runs: FailureSource["runs"],
): boolean {
  if (item.status !== "failed") return false;
  if (item.monitor === true || item.completionWake === "always") return true;
  const run = runs.find((candidate) => candidate.id === item.runId);
  return (
    run !== undefined &&
    !LIVE_OR_QUEUED_RUN.has(run.status) &&
    run.completedAt !== null &&
    item.completedAt !== null &&
    DateTime.toEpochMillis(item.completedAt) > DateTime.toEpochMillis(run.completedAt)
  );
}

interface PullRequestStampAt {
  readonly key: string;
  readonly headSha: string | null;
  readonly at: ThreadSequence;
}

/** Every failure the chat shows or once showed, oldest first, before any report. */
function promachosFailureOccurrences(
  source: FailureSource,
): ReadonlyArray<PromachosFailureOccurrence> {
  const shown = shownItems(source);
  const byId = new Map<string, PromachosFailureOccurrence>();
  const add = (occurrence: PromachosFailureOccurrence) => {
    if (!byId.has(occurrence.id)) byId.set(occurrence.id, occurrence);
  };
  const rowOrdinals = new Map<string, number>();
  for (const { item } of shown) {
    if (item.type === "subagent") rowOrdinals.set(String(item.subagentId), item.ordinal);
  }
  // The thread's own records are authoritative; a fork has only the rows it inherited.
  const recordIds = new Set(source.subagents.map((task) => String(task.id)));
  for (const task of source.subagents) {
    const id = String(task.id);
    for (const occurrence of taskOccurrences(
      { ...task, id, threadId: String(task.threadId) },
      true,
      rowOrdinals.get(id) ?? -1,
    )) {
      add(occurrence);
    }
  }
  const stamps: PullRequestStampAt[] = [];
  const pullRequestFailures: Array<
    PromachosFailureOccurrence & { readonly prKey: string; readonly headSha: string | null }
  > = [];
  for (const { item, own } of shown) {
    if (item.type === "subagent" && !recordIds.has(String(item.subagentId))) {
      const id = String(item.subagentId);
      for (const occurrence of taskOccurrences(
        { ...item, id, threadId: String(item.threadId) },
        own,
        item.ordinal,
      )) {
        add(occurrence);
      }
    }
    const commandEnded =
      item.type === "command_execution" ? (item.completedAt ?? item.startedAt) : null;
    if (
      item.type === "command_execution" &&
      commandEnded !== null &&
      failedInBackground(item, source.runs)
    ) {
      add({
        id: `command:${item.id}`,
        kind: "command",
        failedAt: DateTime.formatIso(commandEnded),
        // A status line is "after" the failure once its run has ended: the next run's lines.
        at: { threadId: String(item.threadId), ordinal: nextRunOrdinal(shown, item), own },
        jobIds: null,
        title: cleanTitle(item.title || item.input),
        taskId: null,
        open: null,
        remoteChild: undefined,
      });
    }
    // Each pull request in a watch wake carries its own outcome and failing checks.
    if (
      item.type === "notification" &&
      item.source.kind === "monitor" &&
      item.source.pullRequest !== undefined
    ) {
      const at = { threadId: String(item.threadId), ordinal: item.ordinal + 1, own };
      const sent = item.completedAt ?? item.startedAt;
      const all = [item.source.pullRequest, ...(item.source.otherPullRequests ?? [])];
      for (const stamp of all) {
        const prKey = `${stamp.host}/${stamp.repository}#${stamp.number}`;
        stamps.push({ key: prKey, headSha: stamp.headSha, at });
        const outcome = stamp.section?.outcome ?? (all.length === 1 ? item.outcome : undefined);
        if (outcome !== "failed" || sent === null) continue;
        const checks = stamp.failedChecks === undefined ? null : [...stamp.failedChecks].sort();
        const summary = stamp.section?.summary ?? item.summary;
        pullRequestFailures.push({
          id: `pull_request:${prKey}@${stamp.headSha ?? item.id}:${checks?.join(",") ?? summary}`,
          kind: "pull_request",
          failedAt: DateTime.formatIso(sent),
          at,
          jobIds: [pullRequestUrl(source, stamp)],
          title: cleanTitle(summary),
          taskId: null,
          open: null,
          remoteChild: undefined,
          prKey,
          headSha: stamp.headSha,
        });
      }
    }
  }
  for (const { prKey, headSha, ...occurrence } of pullRequestFailures) {
    // A later wake about a newer head of the same pull request supersedes this head's failures.
    const superseded = stamps.some(
      (stamp) =>
        stamp.key === prKey &&
        stamp.headSha !== null &&
        stamp.headSha !== headSha &&
        comesAfter(stamp.at, occurrence.at),
    );
    if (!superseded) add(occurrence);
  }
  return [...byId.values()].sort(
    (left, right) => Date.parse(left.failedAt) - Date.parse(right.failedAt),
  );
}

/** The first ordinal of a later run than the item's: lines there follow its end. */
function nextRunOrdinal(shown: ReadonlyArray<ShownItem>, item: ThreadStructureTurnItem): number {
  let next = Number.POSITIVE_INFINITY;
  for (const { item: other } of shown) {
    if (
      other.threadId === item.threadId &&
      other.runId !== item.runId &&
      other.ordinal > item.ordinal &&
      other.ordinal < next
    ) {
      next = other.ordinal;
    }
  }
  return next;
}

function cleanTitle(text: string): string {
  return text.replace(/\s+/gu, " ").trim();
}

/** The failures no status line has reported yet: the red lines. */
export function promachosUnreportedFailures(
  source: FailureSource,
): ReadonlyArray<PromachosFailureOccurrence> {
  const reports = failureReports(shownItems(source));
  return promachosFailureOccurrences(source).filter(
    (occurrence) => !isFailureReported(occurrence, reports),
  );
}

// More red lines than this for one job fold their oldest into "+N more".
const SHOWN_FAILURES_PER_JOB = 20;

export interface PromachosFailureNotice {
  readonly key: string;
  readonly failedAt: string;
  readonly notice: PromachosNotice;
}

/** The red lines as chat notices, placed where each failure happened. */
export function promachosFailureNotices(
  source: FailureSource,
  resolve: M = mFallback,
): ReadonlyArray<PromachosFailureNotice> {
  const unreported = promachosUnreportedFailures(source);
  const perJob = new Map<string, PromachosFailureOccurrence[]>();
  for (const occurrence of unreported) {
    const job = occurrence.jobIds?.[0] ?? occurrence.id;
    perJob.set(job, [...(perJob.get(job) ?? []), occurrence]);
  }
  const hidden = new Map<string, number>();
  for (const occurrences of perJob.values()) {
    const folded = occurrences.length - SHOWN_FAILURES_PER_JOB;
    if (folded <= 0) continue;
    for (const occurrence of occurrences.slice(0, folded)) hidden.set(occurrence.id, 0);
    hidden.set(occurrences[folded]!.id, folded);
  }
  return unreported.flatMap((occurrence) => {
    const more = hidden.get(occurrence.id);
    if (more === 0) return [];
    const label =
      occurrence.kind === "task"
        ? more === undefined
          ? resolve(msg`${{ title: occurrence.title }} failed`)
          : resolve(msg`${{ title: occurrence.title }} failed, +${{ count: more }} more`)
        : more === undefined
          ? occurrence.title
          : resolve(msg`${{ title: occurrence.title }}, +${{ count: more }} more`);
    return [
      {
        key: occurrence.id,
        failedAt: occurrence.failedAt,
        notice: {
          label,
          tone: "failed" as const,
          alert: true as const,
          ...(occurrence.taskId === null
            ? {}
            : {
                target: {
                  subagentId: NodeId.make(occurrence.taskId),
                  ...(occurrence.open === null
                    ? {}
                    : {
                        threadId: occurrence.open.threadId,
                        environmentId: occurrence.open.environmentId,
                      }),
                  ...(occurrence.remoteChild === undefined
                    ? {}
                    : { remoteChild: occurrence.remoteChild }),
                },
              }),
        },
      },
    ];
  });
}
