import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import {
  explicitLimitResume,
  limitRecoveryCommand,
} from "../orchestration-v2/usageLimitRecovery.ts";
import * as ServerSettings from "../serverSettings.ts";

/** The run the usage-limit sweep will resume by itself, and when. */
export interface LimitResume {
  readonly runId: RunId;
  readonly resetAt: string;
}

/**
 * Whether the usage-limit sweep resumes this thread's limited run, armed already or on its next
 * tick. It asks the sweep's own query and arm rule, so whoever waits for a reset waits for a resume
 * that comes: a workflow step or a settled parent's child resumes only when the user chose it.
 */
export const readLimitResume = Effect.fn("Prism.readLimitResume")(function* (threadId: ThreadId) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* (yield* ServerSettings.ServerSettingsService).getSettings;
  const now = yield* DateTime.now;
  const [candidate] = yield* projections.getLimitRecoveryCandidates({
    threadId,
    now,
    autoResume: settings.autoResumeLimitedThreads,
    snooze: settings.snoozeLimitedThreads,
    includePendingResumes: true,
  });
  if (!candidate?.latestRunId || !candidate.usageLimitResetAt) return null;
  const resume: LimitResume = {
    runId: candidate.latestRunId,
    resetAt: candidate.usageLimitResetAt,
  };
  const { limitRecovery, lineage } = candidate;
  if (
    limitRecovery?.autoResume &&
    limitRecovery.runId === resume.runId &&
    limitRecovery.resetAt === resume.resetAt
  ) {
    // Older servers armed workflow steps too; the next sweep keeps only a resume the user chose.
    if (!lineage.workflowStep || limitRecovery.explicitResume !== undefined) return resume;
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
    return explicitLimitResume(limitRecovery, runs) ? resume : null;
  }
  const arm = limitRecoveryCommand(
    candidate,
    settings.autoResumeLimitedThreads,
    DateTime.toEpochMillis(now),
    settings.snoozeLimitedThreads,
  );
  return arm?.type === "thread.metadata.update" && arm.limitRecovery?.autoResume === true
    ? resume
    : null;
});
