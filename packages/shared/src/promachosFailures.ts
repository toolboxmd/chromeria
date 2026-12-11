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
