import {
  isOrchestrationV2WorkActive,
  NodeId,
  type OrchestrationV2Notification,
  type OrchestrationV2RemoteTaskChild,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import {
  pendingBackgroundTurnItems,
  pullRequestWatchTaskId,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { runGroupMembers } from "@t3tools/shared/runGroups";
import { failureReports, isFailureReported } from "@t3tools/shared/promachosFailures";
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
 * server), a failed pull request watch wake, or a failed command nobody answered. Its id stays the
 * same however often the chat is read, and `sequence` is the store-wide write sequence it was
 * written at, which a fork keeps.
 */
export interface PromachosFailureOccurrence {
  readonly id: string;
  readonly kind: PromachosFailureKind;
  readonly failedAt: string;
  readonly sequence: number;
  /** The jobs a status line names to report it; null when any failed or needs_you line does. */
  readonly jobIds: ReadonlyArray<string> | null;
  readonly title: string;
  readonly taskId: string | null;
  readonly open: SubagentChildTarget | null;
  readonly remoteChild: OrchestrationV2RemoteTaskChild | undefined;
}

type FailureSource = Pick<ThreadStructure, "turnItems" | "subagents" | "runs"> &
  Partial<Pick<ThreadStructure, "visibleTurnItems">> & {
    readonly thread?: Pick<ThreadStructure["thread"], "pullRequests" | "pullRequestFailures">;
  };

type FailureTask = Pick<
  OrchestrationV2Subagent,
  "title" | "prompt" | "childThreadId" | "remoteChild" | "status" | "completedAt" | "failures"
> & {
  readonly id: string;
  readonly runGroupId?: string | undefined;
  readonly updatedAt?: DateTime.Utc;
};

/** The thread's own and inherited items once each: a fork shows its source's rows too. */
function shownItems(source: FailureSource): ReadonlyArray<ThreadStructureTurnItem> {
  const byId = new Map<string, ThreadStructureTurnItem>();
  for (const item of source.turnItems) byId.set(String(item.id), item);
  for (const visible of source.visibleTurnItems ?? []) {
    if (!byId.has(String(visible.item.id))) byId.set(String(visible.item.id), visible.item);
  }
  return [...byId.values()];
}

function taskOccurrences(
  task: FailureTask,
  /** The sequence of the task's row's latest write, for a failure recorded without one. */
  rowSequence: number,
): ReadonlyArray<PromachosFailureOccurrence> {
  const occurrence = (
    id: string,
    failedAt: string,
    sequence: number,
    runGroupId: string | undefined,
  ): PromachosFailureOccurrence => ({
    id: `task:${task.id}:${id}`,
    kind: "task",
    failedAt,
    sequence,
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
        failure.sequence ?? rowSequence,
        failure.runGroupId ?? task.runGroupId,
      ),
    );
  }
  const occurrences: PromachosFailureOccurrence[] = [];
  // Before `failures`, and for a provider's own subagent, a failure is only the task's status.
  if (task.status === "failed" && task.completedAt !== null) {
    const failedAt = DateTime.formatIso(task.completedAt);
    occurrences.push(occurrence(`at:${failedAt}`, failedAt, rowSequence, task.runGroupId));
  }
  // A remote follow-up failure from before `failures` lives only in its latest result.
  const latest = task.remoteChild?.latestResult;
  if (
    task.updatedAt !== undefined &&
    latest?.status === "failed" &&
    latest.runId !== task.remoteChild?.originalResult?.runId
  ) {
    occurrences.push(
      occurrence(latest.runId, DateTime.formatIso(task.updatedAt), rowSequence, task.runGroupId),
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

const ACTIVE_RUN = new Set(["queued", "preparing", "starting", "running", "waiting"]);

/** Every failure the chat shows or once showed, oldest first, before any report. */
function promachosFailureOccurrences(
  source: FailureSource,
): ReadonlyArray<PromachosFailureOccurrence> {
  const items = shownItems(source);
  const ownItemIds = new Set(source.turnItems.map((item) => String(item.id)));
  const byId = new Map<string, PromachosFailureOccurrence>();
  const add = (occurrence: PromachosFailureOccurrence) => {
    if (!byId.has(occurrence.id)) byId.set(occurrence.id, occurrence);
  };
  const rowSequences = new Map<string, number>();
  for (const item of items) {
    if (item.type === "subagent")
      rowSequences.set(String(item.subagentId), item.writeSequence ?? 0);
  }
  // The thread's own records are authoritative; a fork has only the rows it inherited.
  const recordIds = new Set(source.subagents.map((task) => String(task.id)));
  for (const task of source.subagents) {
    const id = String(task.id);
    for (const occurrence of taskOccurrences({ ...task, id }, rowSequences.get(id) ?? 0)) {
      add(occurrence);
    }
  }
  // An inherited watch wake is its own failure of each pull request it failed for, keyed by the
  // sequence it was written at, so it and the source's record entry are one failure.
  const addPullRequestFailures = (
    wake: Pick<OrchestrationV2Notification, "source" | "outcome" | "summary" | "sequence">,
    wakeId: string,
    failedAt: string,
    rowSequence: number | undefined,
  ) => {
    if (wake.source.kind !== "monitor" || wake.source.pullRequest === undefined) return;
    const stamps = [wake.source.pullRequest, ...(wake.source.otherPullRequests ?? [])];
    for (const stamp of stamps) {
      const outcome = stamp.section?.outcome ?? (stamps.length === 1 ? wake.outcome : undefined);
      if (outcome !== "failed") continue;
      add({
        id: `pull_request:${wake.sequence ?? wakeId}:${stamp.host}/${stamp.repository}#${stamp.number}`,
        kind: "pull_request",
        failedAt,
        sequence: wake.sequence ?? rowSequence ?? 0,
        jobIds: [pullRequestUrl(source, stamp)],
        title: cleanTitle(stamp.section?.summary ?? wake.summary),
        taskId: null,
        open: null,
        remoteChild: undefined,
      });
    }
  };
  const activeRuns = new Set(
    source.runs.filter((run) => ACTIVE_RUN.has(run.status)).map((run) => String(run.id)),
  );
  for (const item of items) {
    if (item.type === "subagent" && !recordIds.has(String(item.subagentId))) {
      const id = String(item.subagentId);
      for (const occurrence of taskOccurrences({ ...item, id }, item.writeSequence ?? 0)) {
        add(occurrence);
      }
    }
    // A failed command counts once its run ends, unless the agent replied after it in that run.
    // A run this thread does not list is a source's, which ended before the fork.
    if (item.type === "command_execution" && item.status === "failed") {
      const sequence = item.writeSequence ?? 0;
      const answered = items.some(
        (other) =>
          other.type === "assistant_message" &&
          other.runId === item.runId &&
          // Only a finished reply begun after the failure answers it; a cut one never does.
          other.status === "completed" &&
          (other.writeSequence ?? 0) > sequence,
      );
      const ended = item.completedAt ?? item.startedAt;
      if (!activeRuns.has(String(item.runId)) && !answered && ended !== null) {
        add({
          id: `command:${item.id}`,
          kind: "command",
          failedAt: DateTime.formatIso(ended),
          sequence,
          jobIds: null,
          title: cleanTitle(item.title || item.input),
          taskId: null,
          open: null,
          remoteChild: undefined,
        });
      }
    }
    // A fork has no failure record of its own; it shows the watch wakes it inherited.
    if (item.type === "notification" && !ownItemIds.has(String(item.id))) {
      const sent = item.completedAt ?? item.startedAt;
      if (sent !== null) {
        addPullRequestFailures(item, String(item.id), DateTime.formatIso(sent), item.writeSequence);
      }
    }
  }
  // The thread's append-only record: every pull request a watch wake reported failing, kept
  // however the wake is later pruned, restamped, promoted or cancelled.
  for (const failure of source.thread?.pullRequestFailures ?? []) {
    add({
      id: `pull_request:${failure.sequence ?? failure.wakeId}:${failure.host}/${failure.repository}#${failure.number}`,
      kind: "pull_request",
      failedAt: failure.failedAt,
      sequence: failure.sequence ?? 0,
      jobIds: [pullRequestUrl(source, failure)],
      title: cleanTitle(failure.summary),
      taskId: null,
      open: null,
      remoteChild: undefined,
    });
  }
  return [...byId.values()].sort(
    (left, right) => Date.parse(left.failedAt) - Date.parse(right.failedAt),
  );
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
