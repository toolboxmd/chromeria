import type {
  OrchestrationV2AppThread,
  OrchestrationV2PromachosFailureLine,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { statusLineFromToolItem } from "./toolOutput.ts";

/**
 * Fork (promachos-mode): what clears a red failure line: a `failed`/`needs_you` status line written
 * after it that names its job, or any such line for a failure no job names. "After" compares the
 * store-wide write sequences, never wall clocks.
 */
export interface FailureReport {
  readonly kind: string;
  readonly jobId: string | undefined;
  readonly sequence: number;
}

interface ReportItem {
  readonly type: string;
  readonly status: string;
  readonly writeSequence?: number | undefined;
  readonly toolName?: string | null;
  readonly output?: unknown;
}

function failureReports(items: Iterable<ReportItem>): ReadonlyArray<FailureReport> {
  const reports: FailureReport[] = [];
  for (const item of items) {
    if (item.type !== "dynamic_tool" || item.status !== "completed") continue;
    if (item.writeSequence === undefined) continue;
    const line = statusLineFromToolItem({ toolName: item.toolName, output: item.output });
    if (line === undefined || (line.kind !== "failed" && line.kind !== "needs_you")) continue;
    reports.push({ kind: line.kind, jobId: line.job?.id, sequence: item.writeSequence });
  }
  return reports;
}

/** Whether a report written after the failure names one of its jobs (any report when none). */
function isFailureReported(
  failure: { readonly jobIds: ReadonlyArray<string> | null; readonly sequence: number },
  reports: ReadonlyArray<FailureReport>,
): boolean {
  return reports.some(
    (report) =>
      report.sequence > failure.sequence &&
      (failure.jobIds === null ||
        (report.jobId !== undefined && failure.jobIds.includes(report.jobId))),
  );
}

interface PullRequestFailureKey {
  readonly wakeId: string;
  readonly host: string;
  readonly repository: string;
  readonly number: number;
}

/** Identifies one failure in a pull request failure record: one wake, one pull request. */
const pullRequestFailureKey = (failure: PullRequestFailureKey) =>
  `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`;

/**
 * A thread's pull request failure record after a `thread.pull-request-failures-recorded`: it only
 * grows, and keeps one entry per wake and pull request, at the earliest sequence written for it.
 * Applying the same event twice changes nothing.
 */
export function applyPullRequestFailuresRecorded<
  Failure extends PullRequestFailureKey & { readonly sequence?: number | undefined },
>(
  existing: ReadonlyArray<Failure> | undefined,
  recorded: { readonly added: ReadonlyArray<Failure> },
): ReadonlyArray<Failure> {
  const byKey = new Map(
    (existing ?? []).map((failure) => [pullRequestFailureKey(failure), failure]),
  );
  for (const failure of recorded.added) {
    const key = pullRequestFailureKey(failure);
    const known = byKey.get(key);
    if (known === undefined || (failure.sequence ?? Infinity) < (known.sequence ?? Infinity)) {
      byKey.set(key, failure);
    }
  }
  return [...byKey.values()];
}

/**
 * Any other thread write keeps the failure record and the red lines: only their own events change
 * them.
 */
export function keepPromachosFailures<
  Thread extends {
    readonly pullRequestFailures?: unknown;
    readonly promachosFailureLines?: unknown;
  },
>(previous: Thread | null | undefined, next: Thread): Thread {
  if (previous === null || previous === undefined) return next;
  const { pullRequestFailures, promachosFailureLines } = previous;
  return {
    ...next,
    ...(pullRequestFailures === undefined ? {} : { pullRequestFailures }),
    ...(promachosFailureLines === undefined ? {} : { promachosFailureLines }),
  };
}

/** What the red lines are derived from: the whole thread, never one page of it. */
export interface FailureSource {
  readonly thread: Pick<OrchestrationV2AppThread, "pullRequests" | "pullRequestFailures">;
  readonly subagents: ReadonlyArray<OrchestrationV2Subagent>;
  readonly runs: ReadonlyArray<Pick<OrchestrationV2Run, "id" | "status">>;
  readonly turnItems: ReadonlyArray<OrchestrationV2TurnItem>;
  /** A fork's rows inherited from its sources. */
  readonly visibleTurnItems?: ReadonlyArray<{ readonly item: OrchestrationV2TurnItem }>;
}

interface Occurrence {
  readonly line: OrchestrationV2PromachosFailureLine;
  readonly sequence: number;
  /** The jobs a status line names to report it; null when any failed or needs_you line does. */
  readonly jobIds: ReadonlyArray<string> | null;
}

type FailureTask = Pick<
  OrchestrationV2Subagent,
  "title" | "prompt" | "childThreadId" | "remoteChild" | "status" | "completedAt" | "failures"
> & {
  readonly id: string;
  readonly runGroupId?: string | undefined;
  readonly updatedAt?: DateTime.Utc | undefined;
};

function cleanTitle(text: string): string {
  return text.replace(/\s+/gu, " ").trim();
}

/** The thread's own and inherited items once each: a fork shows its source's rows too. */
function shownItems(source: FailureSource): ReadonlyArray<OrchestrationV2TurnItem> {
  const byId = new Map<string, OrchestrationV2TurnItem>();
  for (const item of source.turnItems) byId.set(String(item.id), item);
  for (const visible of source.visibleTurnItems ?? []) {
    if (!byId.has(String(visible.item.id))) byId.set(String(visible.item.id), visible.item);
  }
  return [...byId.values()];
}

function taskOccurrences(task: FailureTask, rowSequence: number): ReadonlyArray<Occurrence> {
  const occurrence = (
    id: string,
    failedAt: string,
    sequence: number,
    runGroupId: string | undefined,
  ): Occurrence => ({
    line: {
      id: `task:${task.id}:${id}`,
      kind: "task",
      failedAt,
      title: cleanTitle(task.title ?? task.prompt),
      job: task.id,
      task: {
        subagentId: task.id as OrchestrationV2Subagent["id"],
        childThreadId: task.childThreadId,
        ...(task.remoteChild === undefined ? {} : { remoteChild: task.remoteChild }),
      },
    },
    sequence,
    jobIds: [task.id, ...(runGroupId === undefined ? [] : [runGroupId])],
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
  const occurrences: Occurrence[] = [];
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
    (source.thread.pullRequests ?? []).find(
      (link) =>
        link.host === stamp.host &&
        link.repository === stamp.repository &&
        link.number === stamp.number,
    )?.url ?? `https://${stamp.host}/${stamp.repository}/pull/${stamp.number}`
  );
}

const ACTIVE_RUN = new Set(["queued", "preparing", "starting", "running", "waiting"]);

/** Every failure the thread shows or once showed, before any report. */
function failureOccurrences(source: FailureSource): ReadonlyArray<Occurrence> {
  const items = shownItems(source);
  const byId = new Map<string, Occurrence>();
  const add = (occurrence: Occurrence) => {
    if (!byId.has(occurrence.line.id)) byId.set(occurrence.line.id, occurrence);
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
          line: {
            id: `command:${item.id}`,
            kind: "command",
            failedAt: DateTime.formatIso(ended),
            title: cleanTitle(item.title || item.input),
            job: `command:${item.id}`,
          },
          sequence,
          jobIds: null,
        });
      }
    }
  }
  // Every pull request a watch wake reported failing, however the wake later changed.
  for (const failure of source.thread.pullRequestFailures ?? []) {
    const url = pullRequestUrl(source, failure);
    add({
      line: {
        id: `pull_request:${failure.wakeId}:${failure.host}/${failure.repository}#${failure.number}`,
        kind: "pull_request",
        failedAt: failure.failedAt,
        title: cleanTitle(failure.summary),
        job: url,
      },
      sequence: failure.sequence ?? 0,
      jobIds: [url],
    });
  }
  return [...byId.values()];
}

/**
 * Fork (promachos-mode): the red lines, oldest first: every failure no `failed`/`needs_you` status
 * line written after it has reported. Derive them from the whole thread; one page of it misses
 * old failures and old reports alike.
 */
export function promachosFailureLines(
  source: FailureSource,
): ReadonlyArray<OrchestrationV2PromachosFailureLine> {
  const reports = failureReports(shownItems(source));
  return failureOccurrences(source)
    .filter((occurrence) => !isFailureReported(occurrence, reports))
    .map((occurrence) => occurrence.line)
    .sort((left, right) => Date.parse(left.failedAt) - Date.parse(right.failedAt));
}
