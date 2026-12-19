import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";
import { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { assertProjectWorktree } from "./workspaceAccess.ts";

/** Client delegation uses the same destination access and preparation as MCP. */
export const dispatchDelegatedRequest = Effect.fn("childThreads.dispatchDelegatedRequest")(
  function* (command: Extract<OrchestrationV2Command, { type: "delegated_task.request" }>) {
    const threads = yield* ThreadManagementService;
    const projects = yield* ProjectStoreV2;
    const launches = yield* ThreadLaunchService;
    const parent = yield* threads.getThreadShell(command.parentThreadId);
    if (parent === null)
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "Parent thread was not found.",
      });
    const projectId = command.projectId ?? parent.projectId;
    const destination = yield* projects.getShell(projectId).pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to read destination project.",
          }),
      ),
    );
    if (Option.isNone(destination))
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Project ${projectId} was not found.`,
      });
    if (command.workspaceStrategy?.type === "existing_worktree") {
      yield* assertProjectWorktree(
        destination.value.workspaceRoot,
        command.workspaceStrategy.worktreePath,
      );
    }
    const result = yield* threads.dispatch(command);
    const child = result.storedEvents.find((stored) => stored.event.type === "thread.created");
    if (child?.event.type === "thread.created") {
      const run = result.storedEvents.find(
        (stored) =>
          stored.event.type === "run.created" && stored.event.threadId === child.event.threadId,
      );
      if (run?.event.type === "run.created")
        yield* launches.prepareRun({
          commandId: command.commandId,
          threadId: child.event.threadId,
          runId: run.event.payload.id,
        });
    }
    return result;
  },
);
