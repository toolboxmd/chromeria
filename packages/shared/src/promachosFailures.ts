import { statusLineFromToolItem } from "./toolOutput.ts";

/**
 * Fork (promachos-mode): the reports that clear a Promachos chat's red failure lines. A
 * `send_to_user` status line of kind `failed` or `needs_you` that names a job (a task, Run group
 * or pull request) reports every failure of that job that happened before it.
 */
export interface FailureReport {
  readonly jobId: string;
  readonly atMs: number;
}

interface ReportItem {
  readonly type: string;
  readonly status: string;
  readonly toolName?: string | null;
  readonly output?: unknown;
  readonly completedAt: { readonly epochMilliseconds: number } | null;
}

export function failureReports(items: Iterable<ReportItem>): ReadonlyArray<FailureReport> {
  const reports: FailureReport[] = [];
  for (const item of items) {
    if (item.type !== "dynamic_tool" || item.status !== "completed" || item.completedAt === null) {
      continue;
    }
    const line = statusLineFromToolItem({ toolName: item.toolName, output: item.output });
    if (line?.job === undefined || (line.kind !== "failed" && line.kind !== "needs_you")) continue;
    reports.push({ jobId: line.job.id, atMs: item.completedAt.epochMilliseconds });
  }
  return reports;
}

/** Whether a report written after the failure names one of its jobs. */
export function isFailureReported(
  failure: { readonly jobIds: ReadonlyArray<string>; readonly atMs: number },
  reports: ReadonlyArray<FailureReport>,
): boolean {
  return reports.some(
    (report) => report.atMs > failure.atMs && failure.jobIds.includes(report.jobId),
  );
}
