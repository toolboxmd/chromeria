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
import { statusLineFromToolItem, type StatusLine } from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import { mFallback, msg, plural, part, type M } from "gt-i18n";

import type { ThreadStructure, ThreadStructureTurnItem } from "../state/models.ts";
import type { PendingBackgroundWorkItem } from "../state/threadExecution.ts";
import { isPromachosFailedRow, type PromachosNotice } from "./items.ts";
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

export interface PromachosFailureLine {
  /** One failure: `taskId:failedAt`, so a later failure of the same task is a new line. */
  readonly key: string;
  readonly taskId: string;
  readonly runGroupId: string | null;
  readonly title: string;
  readonly failedAt: string;
  readonly open: SubagentChildTarget | null;
  readonly remoteChild: OrchestrationV2RemoteTaskChild | undefined;
}

type FailureSource = Pick<ThreadStructure, "turnItems" | "subagents"> &
  Partial<Pick<ThreadStructure, "visibleTurnItems">> & {
    readonly thread?: Pick<ThreadStructure["thread"], "pullRequests">;
  };

type FailureTask = Pick<
  OrchestrationV2Subagent,
  "title" | "prompt" | "childThreadId" | "remoteChild" | "runGroupId"
> & { readonly id: string };

/** The thread's own and inherited items once each: forks show their source's rows too. */
function shownItems(source: FailureSource): ReadonlyArray<ThreadStructureTurnItem> {
  const byId = new Map<string, ThreadStructureTurnItem>();
  for (const item of source.turnItems) byId.set(String(item.id), item);
  for (const visible of source.visibleTurnItems ?? []) {
    if (!byId.has(String(visible.item.id))) byId.set(String(visible.item.id), visible.item);
  }
  return [...byId.values()];
}

interface FailedRow {
  readonly itemId: string;
  readonly type: ThreadStructureTurnItem["type"];
  readonly atMs: number;
  /** The jobs a status line names to report it: tasks, their Run groups, a pull request URL. */
  readonly jobIds: ReadonlySet<string>;
}

function failedRows(source: FailureSource, items: ReadonlyArray<ThreadStructureTurnItem>) {
  const groupOf = new Map(
    source.subagents.flatMap((task) =>
      task.runGroupId === undefined ? [] : [[String(task.id), task.runGroupId] as const],
    ),
  );
  const withGroups = (taskIds: ReadonlyArray<string>) =>
    new Set(taskIds.flatMap((id) => [id, ...(groupOf.has(id) ? [groupOf.get(id)!] : [])]));
  const rows: FailedRow[] = [];
  for (const item of items) {
    if (!isPromachosFailedRow(item)) continue;
    const atMs = epochMillis(item.completedAt ?? item.startedAt);
    let jobIds: ReadonlySet<string> = new Set();
    if (item.type === "subagent") jobIds = withGroups([String(item.subagentId)]);
    if (item.type === "notification" && item.source.kind === "delegated_task") {
      jobIds = withGroups(item.source.taskIds.map(String));
    }
    if (item.type === "notification" && item.source.kind === "monitor") {
      const stamp = item.source.pullRequest;
      const link = (source.thread?.pullRequests ?? []).find(
        (candidate) =>
          stamp !== undefined &&
          candidate.host === stamp.host &&
          candidate.repository === stamp.repository &&
          candidate.number === stamp.number,
      );
      if (link !== undefined) jobIds = new Set([link.url]);
    }
    rows.push({ itemId: String(item.id), type: item.type, atMs, jobIds });
  }
  return rows;
}

/**
 * Failures in a Promachos chat. A failed task, wake or command row stays as its own red line;
 * `reportedItemIds` lists the rows a later `failed` or `needs_you` status line naming their job
 * has reported, which hide. A task failure with no failed row, such as a follow-up recorded only
 * in `failures`, gets a red line of its own in `lines`. Replies report nothing.
 */
export interface PromachosFailureView {
  readonly lines: ReadonlyArray<PromachosFailureNotice>;
  readonly reportedItemIds: ReadonlySet<string>;
}

export function promachosFailures(
  source: FailureSource,
  resolve: M = mFallback,
): PromachosFailureView {
  const items = shownItems(source);
  const reports = postedStatusLines(items).filter(
    (entry) =>
      entry.line.job !== undefined &&
      (entry.line.kind === "failed" || entry.line.kind === "needs_you"),
  );
  const reported = (jobIds: ReadonlySet<string>, atMs: number) =>
    reports.some((entry) => entry.atMs > atMs && jobIds.has(entry.line.job!.id));
  const rows = failedRows(source, items);
  return {
    lines: failureNotices(failureLines(source, rows, reported), resolve),
    reportedItemIds: new Set(
      rows.filter((row) => reported(row.jobIds, row.atMs)).map((row) => row.itemId),
    ),
  };
}

// A wake is stamped a moment after the failure it reports, never much before.
const ROW_CLOCK_SLACK_MS = 1_000;

function failureLines(
  source: FailureSource,
  rows: ReadonlyArray<FailedRow>,
  reported: (jobIds: ReadonlySet<string>, atMs: number) => boolean,
): ReadonlyArray<PromachosFailureLine> {
  const lines = new Map<string, PromachosFailureLine>();
  const add = (task: FailureTask, key: string, failedAt: string, shown: boolean) => {
    if (shown || lines.has(key)) return;
    const named = new Set([task.id, ...(task.runGroupId ? [task.runGroupId] : [])]);
    if (reported(named, Date.parse(failedAt))) return;
    lines.set(key, {
      key,
      taskId: task.id,
      runGroupId: task.runGroupId ?? null,
      title: taskTitle(task),
      failedAt,
      open: subagentChildTarget(task),
      remoteChild: task.remoteChild,
    });
  };
  for (const record of source.subagents) {
    const task = { ...record, id: String(record.id) };
    const naming = rows.filter((row) => row.jobIds.has(task.id));
    // The task's failed row shows its recorded failure; a failed wake after it shows a follow-up's.
    const wakeShows = (failedAt: string) =>
      naming.some(
        (row) =>
          row.type === "notification" && row.atMs >= Date.parse(failedAt) - ROW_CLOCK_SLACK_MS,
      );
    const first =
      record.status === "failed" && record.completedAt !== null
        ? DateTime.formatIso(record.completedAt)
        : null;
    if (first !== null) add(task, `${task.id}:${first}`, first, naming.length > 0);
    for (const failure of record.failures ?? []) {
      if (failure.completedAt === first) continue;
      add(
        task,
        `${task.id}:${failure.completedAt}`,
        failure.completedAt,
        wakeShows(failure.completedAt),
      );
    }
    // Records from before `failures` keep only the newest remote result.
    const latest = record.remoteChild?.latestResult;
    if (
      record.failures === undefined &&
      latest?.status === "failed" &&
      latest.runId !== record.remoteChild?.originalResult?.runId
    ) {
      add(
        task,
        `${task.id}:${latest.eventId}`,
        DateTime.formatIso(record.updatedAt),
        naming.some((row) => row.type === "notification"),
      );
    }
  }
  return [...lines.values()].sort(
    (left, right) => Date.parse(left.failedAt) - Date.parse(right.failedAt),
  );
}

/** The derived red lines alone, for callers and tests that need no row bookkeeping. */
export function promachosFailureLines(source: FailureSource): ReadonlyArray<PromachosFailureLine> {
  const items = shownItems(source);
  const reports = postedStatusLines(items).filter(
    (entry) =>
      entry.line.job !== undefined &&
      (entry.line.kind === "failed" || entry.line.kind === "needs_you"),
  );
  return failureLines(source, failedRows(source, items), (jobIds, atMs) =>
    reports.some((entry) => entry.atMs > atMs && jobIds.has(entry.line.job!.id)),
  );
}

/** The red line's text. */
function promachosFailureLabel(line: PromachosFailureLine, resolve: M = mFallback): string {
  return resolve(msg`${{ title: line.title }} failed`);
}

export interface PromachosFailureNotice {
  readonly key: string;
  readonly failedAt: string;
  readonly notice: PromachosNotice;
}

function failureNotices(
  lines: ReadonlyArray<PromachosFailureLine>,
  resolve: M,
): ReadonlyArray<PromachosFailureNotice> {
  return lines.map((line) => ({
    key: line.key,
    failedAt: line.failedAt,
    notice: {
      label: promachosFailureLabel(line, resolve),
      tone: "failed",
      alert: true,
      target: {
        subagentId: NodeId.make(line.taskId),
        ...(line.open === null
          ? {}
          : { threadId: line.open.threadId, environmentId: line.open.environmentId }),
        ...(line.remoteChild === undefined ? {} : { remoteChild: line.remoteChild }),
      },
    },
  }));
}
