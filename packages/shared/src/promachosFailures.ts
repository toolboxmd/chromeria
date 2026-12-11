import { statusLineFromToolItem } from "./toolOutput.ts";

/**
 * Fork (promachos-mode): what clears a red failure line: a later `failed`/`needs_you` status line
 * naming its job, or for a command, any later status line. "Later" is turn-item order, never a
 * wall clock.
 */
export interface ThreadSequence {
  readonly threadId: string;
  /** The first turn-item ordinal of that thread that counts as after. */
  readonly ordinal: number;
  /** Whether the thread shown owns it, rather than a fork inheriting it from its source. */
  readonly own: boolean;
}

export interface FailureReport {
  readonly kind: string;
  readonly jobId: string | undefined;
  readonly at: ThreadSequence;
}

/** Whether `later` was written after `earlier`. A fork's own items follow all it inherited. */
export function comesAfter(later: ThreadSequence, earlier: ThreadSequence): boolean {
  if (later.threadId === earlier.threadId) return later.ordinal >= earlier.ordinal;
  return later.own && !earlier.own;
}

interface ReportItem {
  readonly type: string;
  readonly status: string;
  readonly threadId: string;
  readonly ordinal: number;
  readonly toolName?: string | null;
  readonly output?: unknown;
}

export function failureReports(
  items: Iterable<{ readonly item: ReportItem; readonly own: boolean }>,
): ReadonlyArray<FailureReport> {
  const reports: FailureReport[] = [];
  for (const { item, own } of items) {
    if (item.type !== "dynamic_tool" || item.status !== "completed") continue;
    const line = statusLineFromToolItem({ toolName: item.toolName, output: item.output });
    if (line === undefined) continue;
    reports.push({
      kind: line.kind,
      jobId: line.job?.id,
      at: { threadId: item.threadId, ordinal: item.ordinal, own },
    });
  }
  return reports;
}

/**
 * Whether a report written after the failure covers it: one of kind `failed` or `needs_you` naming
 * one of its jobs, or for a failure no job names (`jobIds: null`), any status line.
 */
export function isFailureReported(
  failure: { readonly jobIds: ReadonlyArray<string> | null; readonly at: ThreadSequence },
  reports: ReadonlyArray<FailureReport>,
): boolean {
  return reports.some(
    (report) =>
      comesAfter(report.at, failure.at) &&
      (failure.jobIds === null ||
        ((report.kind === "failed" || report.kind === "needs_you") &&
          report.jobId !== undefined &&
          failure.jobIds.includes(report.jobId))),
  );
}
