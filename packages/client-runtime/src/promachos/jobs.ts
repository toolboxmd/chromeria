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
  /** The delegated tasks a person can open: the task, or every Run group member. */
  readonly taskIds: ReadonlyArray<string>;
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
        taskIds: members.map((member) => String(member.id)),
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
      taskIds: [String(task.id)],
    });
  }

  const pushBackground = (taskId: string, title: string, needsUser: boolean) => {
    if (claimed.has(taskId)) return;
    claimed.add(taskId);
    jobs.push({
      id: taskId,
      kind: "background",
      title,
      statusLine: null,
      needsUser,
      stopTaskIds: [taskId],
      taskIds: [],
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
          : "") ||
      item.type;
    pushBackground(taskId, title, false);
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
      taskIds: [],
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
    if (job.taskIds.length === 0) {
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
    return job.taskIds.map((taskId) => {
      const task = subagents.find((candidate) => candidate.id === taskId);
      const remoteThreadId = task?.childThreadId == null ? task?.remoteChild?.threadId : undefined;
      return {
        taskId,
        kind: "subagent",
        label: job.taskIds.length === 1 ? label : `${label} · ${task?.model ?? taskId}`,
        childThreadId: task?.childThreadId ?? remoteThreadId,
        childEnvironmentId:
          remoteThreadId === undefined ? undefined : task?.remoteChild?.environmentId,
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
  Partial<Pick<ThreadStructure, "visibleTurnItems">>;

/**
 * A red line per task failure: the recorded one, a follow-up's (`latestOutcome`), and failed rows
 * with no record here, such as a fork's inherited rows. Only a later `failed` or `needs_you`
 * status line naming the task or its Run group clears it; replies do not.
 */
export function promachosFailureLines(source: FailureSource): ReadonlyArray<PromachosFailureLine> {
  const reports = postedStatusLines(source.turnItems).filter(
    (entry) =>
      entry.line.job !== undefined &&
      (entry.line.kind === "failed" || entry.line.kind === "needs_you"),
  );
  const lines = new Map<string, PromachosFailureLine>();
  const add = (
    task: Pick<
      OrchestrationV2Subagent,
      "title" | "prompt" | "childThreadId" | "remoteChild" | "runGroupId"
    > & { readonly id: string },
    failedAt: string,
  ) => {
    const key = `${task.id}:${failedAt}`;
    if (lines.has(key)) return;
    const failedAtMs = Date.parse(failedAt);
    const named = new Set([task.id, ...(task.runGroupId ? [task.runGroupId] : [])]);
    if (reports.some((entry) => entry.atMs > failedAtMs && named.has(entry.line.job!.id))) return;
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
  const recorded = new Set<string>();
  for (const task of source.subagents) {
    const id = String(task.id);
    recorded.add(id);
    if (task.status === "failed" && task.completedAt !== null) {
      add({ ...task, id }, DateTime.formatIso(task.completedAt));
    }
    if (task.latestOutcome?.status === "failed")
      add({ ...task, id }, task.latestOutcome.completedAt);
  }
  const items = [
    ...source.turnItems,
    ...(source.visibleTurnItems ?? []).map((visible) => visible.item),
  ];
  for (const item of items) {
    if (item.type !== "subagent" || item.status !== "failed" || item.completedAt === null) continue;
    const id = String(item.subagentId);
    if (recorded.has(id)) continue;
    add({ ...item, id, runGroupId: undefined }, DateTime.formatIso(item.completedAt));
  }
  return [...lines.values()].sort(
    (left, right) => Date.parse(left.failedAt) - Date.parse(right.failedAt),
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

/** The red failure lines as chat notices that open the failed task. */
export function promachosFailureNotices(
  source: FailureSource,
  resolve: M = mFallback,
): ReadonlyArray<PromachosFailureNotice> {
  return promachosFailureLines(source).map((line) => ({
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
