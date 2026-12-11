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

export function failureReports(items: Iterable<ReportItem>): ReadonlyArray<FailureReport> {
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
export function isFailureReported(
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

const pullRequestFailureKey = (failure: PullRequestFailureKey) =>
  `${failure.wakeId}\u0000${failure.host}/${failure.repository}#${failure.number}`;

/** A thread's pull request failure record after a `thread.pull-request-failures-recorded`. */
export function applyPullRequestFailuresRecorded<Failure extends PullRequestFailureKey>(
  existing: ReadonlyArray<Failure> | undefined,
  recorded: {
    readonly added: ReadonlyArray<Failure>;
    readonly evicted: ReadonlyArray<PullRequestFailureKey>;
  },
): ReadonlyArray<Failure> {
  const evicted = new Set(recorded.evicted.map(pullRequestFailureKey));
  const kept = (existing ?? []).filter((failure) => !evicted.has(pullRequestFailureKey(failure)));
  const known = new Set(kept.map(pullRequestFailureKey));
  return [
    ...kept,
    ...recorded.added.filter((failure) => !known.has(pullRequestFailureKey(failure))),
  ];
}

/** Any other thread write keeps the failure record: only its own event changes it. */
export function keepPullRequestFailures<Thread extends { readonly pullRequestFailures?: unknown }>(
  previous: Thread | null | undefined,
  next: Thread,
): Thread {
  if (previous?.pullRequestFailures === undefined) return next;
  return { ...next, pullRequestFailures: previous.pullRequestFailures };
}
