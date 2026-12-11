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
 * store-wide write sequences, never wall clocks. Kept as the latest such line per job, so each
 * failure is checked in constant time.
 */
interface Reports {
  /** The latest sequence of any reporting line. */
  readonly any: number;
  readonly byJob: ReadonlyMap<string, number>;
}

function isFailureReported(
  failure: { readonly jobIds: ReadonlyArray<string> | null; readonly sequence: number },
  reports: Reports,
): boolean {
  if (failure.jobIds === null) return reports.any > failure.sequence;
  return failure.jobIds.some((job) => (reports.byJob.get(job) ?? -1) > failure.sequence);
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
  /** The rows the chat shows: a fork's inherited ones too, and no undone or superseded row. */
  readonly visibleTurnItems: ReadonlyArray<{ readonly item: OrchestrationV2TurnItem }>;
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

/** The rows the chat shows, once each. */
function shownItems(source: FailureSource): ReadonlyArray<OrchestrationV2TurnItem> {
  const byId = new Map<string, OrchestrationV2TurnItem>();
  for (const visible of source.visibleTurnItems) {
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

/**
 * Every failure the thread shows, and what reported each, in one pass over its rows: a command's
 * answer is the latest completed reply of its run, a report the latest reporting line per job.
 */
function failureOccurrences(source: FailureSource): {
  readonly occurrences: ReadonlyArray<Occurrence>;
  readonly reports: Reports;
} {
  const items = shownItems(source);
  const rowSequences = new Map<string, number>();
  const latestReply = new Map<string, number>();
  const byJob = new Map<string, number>();
  let any = -1;
  for (const item of items) {
    const sequence = item.writeSequence ?? 0;
    if (item.type === "subagent") rowSequences.set(String(item.subagentId), sequence);
    // Only a finished reply answers a failure; a cut one never does.
    if (item.type === "assistant_message" && item.status === "completed" && item.runId !== null) {
      const run = String(item.runId);
      latestReply.set(run, Math.max(latestReply.get(run) ?? -1, sequence));
    }
    if (
      item.type === "dynamic_tool" &&
      item.status === "completed" &&
      item.writeSequence !== undefined
    ) {
      const line = statusLineFromToolItem({ toolName: item.toolName, output: item.output });
      if (line !== undefined && (line.kind === "failed" || line.kind === "needs_you")) {
        any = Math.max(any, sequence);
        const job = line.job?.id;
        if (job !== undefined) byJob.set(job, Math.max(byJob.get(job) ?? -1, sequence));
      }
    }
  }
  const byId = new Map<string, Occurrence>();
  const add = (occurrence: Occurrence) => {
    if (!byId.has(occurrence.line.id)) byId.set(occurrence.line.id, occurrence);
  };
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
      const answered = (latestReply.get(String(item.runId)) ?? -1) > sequence;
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
  return { occurrences: [...byId.values()], reports: { any, byJob } };
}

/**
 * Fork (promachos-mode): the red lines in the order they were written: every failure no
 * `failed`/`needs_you` status line written after it has reported. Derive them from the whole
 * thread; one page of it misses old failures and old reports alike.
 */
export function promachosFailureLines(
  source: FailureSource,
): ReadonlyArray<OrchestrationV2PromachosFailureLine> {
  const { occurrences, reports } = failureOccurrences(source);
  return occurrences
    .filter((occurrence) => !isFailureReported(occurrence, reports))
    .sort((left, right) => left.sequence - right.sequence)
    .map((occurrence) => occurrence.line);
}
