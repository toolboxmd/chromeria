import {
  NodeId,
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadShell,
  type ThreadId,
} from "@t3tools/contracts";
import {
  SEND_TO_USER_STATUS_JOB_MAX_LENGTH,
  SEND_TO_USER_STATUS_MAX_LENGTH,
  type StatusLine,
  type StatusLineJob,
  type StatusLineKind,
} from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { runGroupMembers } from "../orchestration-v2/RunGroups.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import { sourceControlDefinitions } from "../sourceControl/sourceControlDefinitions.ts";
import {
  legacyThreadPullRequestKey,
  threadPullRequestKeysEqual,
  threadPullRequestsOf,
  visibleThreadPullRequests,
} from "../sourceControl/threadPullRequests.ts";

function matchThreadPullRequest(
  shell: OrchestrationV2ThreadShell,
  rawJob: string,
): string | undefined {
  const parsed = sourceControlDefinitions.parseChangeRequestUrl(rawJob)?.link ?? null;
  const lower = rawJob.toLowerCase();
  const links = threadPullRequestsOf(shell);
  for (const link of visibleThreadPullRequests(links)) {
    if (
      link.url.toLowerCase() === lower ||
      (parsed !== null && threadPullRequestKeysEqual(link, parsed))
    ) {
      return link.url;
    }
  }
  const branch = shell.branchPullRequest;
  if (branch != null) {
    const branchKey = legacyThreadPullRequestKey(branch);
    const dismissed = links.some(
      (link) =>
        link.source === "stack-dismissed" &&
        (link.url.toLowerCase() === branch.url.toLowerCase() ||
          threadPullRequestKeysEqual(link, branchKey)),
    );
    if (
      !dismissed &&
      (branch.url.toLowerCase() === lower ||
        (parsed !== null && threadPullRequestKeysEqual(branchKey, parsed)))
    ) {
      return branch.url;
    }
  }
  return undefined;
}

const MAX_ECHOED_JOB_ID_LENGTH = 120;

function formatEchoedJobId(value: string): string {
  return value.length <= MAX_ECHOED_JOB_ID_LENGTH
    ? value
    : `${value.slice(0, MAX_ECHOED_JOB_ID_LENGTH)}...`;
}

function jobTooLongFailure(length: number): OrchestratorMcpFailure {
  return new OrchestratorMcpFailure({
    code: "invalid_request",
    message: `status.job must be at most ${SEND_TO_USER_STATUS_JOB_MAX_LENGTH} characters (got ${length}); omit job if the id is longer.`,
  });
}

const resolveStatusLineJob = Effect.fn("PromachosStatusLines.resolveJob")(function* (
  callerThreadId: ThreadId,
  rawJob: string,
) {
  const trimmed = rawJob.trim();
  if (trimmed.length === 0) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "status.job must not be blank; pass a job id or URL, or omit job.",
    });
  }
  if (trimmed.length > SEND_TO_USER_STATUS_JOB_MAX_LENGTH) {
    return yield* jobTooLongFailure(trimmed.length);
  }

  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads.getThreadRecords(callerThreadId, ["subagents"]).pipe(
    Effect.mapError(
      (cause) =>
        new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: cause.message,
        }),
    ),
  );

  if (
    records.subagents.some(
      (task) =>
        task.origin === "app_owned" && task.threadId === callerThreadId && task.id === trimmed,
    )
  ) {
    return { kind: "delegated_task", id: trimmed } satisfies StatusLineJob;
  }

  if (
    runGroupMembers(records.subagents, NodeId.make(trimmed)).some(
      (task) => task.threadId === callerThreadId,
    )
  ) {
    return { kind: "run_group", id: trimmed } satisfies StatusLineJob;
  }

  const shell = yield* threads.getThreadShell(callerThreadId).pipe(
    Effect.mapError(
      (cause) =>
        new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: cause.message,
        }),
    ),
  );
  if (shell !== null) {
    const prUrl = matchThreadPullRequest(shell, trimmed);
    if (prUrl !== undefined) {
      if (prUrl.length > SEND_TO_USER_STATUS_JOB_MAX_LENGTH) {
        return yield* jobTooLongFailure(prUrl.length);
      }
      return { kind: "pull_request", id: prUrl } satisfies StatusLineJob;
    }
  }

  const scheduledTasks = yield* ScheduledTaskService.ScheduledTaskService;
  const listed = yield* scheduledTasks.list().pipe(
    Effect.mapError(
      (cause) =>
        new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: cause.message,
        }),
    ),
  );
  const matchedSchedule = listed.tasks.find((task) => task.id === trimmed);
  if (matchedSchedule !== undefined) {
    if (matchedSchedule.id.length > SEND_TO_USER_STATUS_JOB_MAX_LENGTH) {
      return yield* jobTooLongFailure(matchedSchedule.id.length);
    }
    return { kind: "scheduled_task", id: matchedSchedule.id } satisfies StatusLineJob;
  }

  return yield* new OrchestratorMcpFailure({
    code: "task_not_found",
    message: `Unknown status job "${formatEchoedJobId(trimmed)}". Pass a delegated task id, Run group id, linked pull request URL, or scheduled task id, or omit job.`,
  });
});

export const buildSendToUserStatusLine = Effect.fn("PromachosStatusLines.build")(function* (input: {
  readonly message: string;
  readonly status: {
    readonly kind: StatusLineKind;
    readonly job?: string | undefined;
  };
}) {
  if (input.message.length > SEND_TO_USER_STATUS_MAX_LENGTH) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `Status line message must be at most ${SEND_TO_USER_STATUS_MAX_LENGTH} characters (got ${input.message.length}).`,
    });
  }
  const text = input.message.replace(/\s+/gu, " ").trim();
  if (text.length === 0) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "Status line message must not be blank.",
    });
  }
  if (input.status.job === undefined) {
    const statusLine: StatusLine = { kind: input.status.kind, text };
    return {
      statusLine,
      message: "Status line shown. Don't repeat it.",
    };
  }
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* McpInvocationContext.requireThreadScope(scope, "send_to_user");
  const job = yield* resolveStatusLineJob(caller.thread.threadId, input.status.job);
  const statusLine: StatusLine = { kind: input.status.kind, text, job };
  return {
    statusLine,
    message: "Status line shown. Don't repeat it.",
  };
});
