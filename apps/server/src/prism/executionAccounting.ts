import type { RunId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ServerCommand,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_PRISM_LANE } from "@t3tools/contracts/prism";
import { continuationRunFields } from "./RecoveryHooks.ts";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";

export function modelFields(selection: ModelSelection) {
  const effort = [
    "reasoningEffort",
    "effort",
    "variant",
    "thinking",
    "thinkingLevel",
    "thoughtEffort",
    "thought_level",
  ]
    .map((id) => getModelSelectionStringOptionValue(selection, id))
    .find((value) => value !== undefined);
  return { requestedModel: selection.model, ...(effort === undefined ? {} : { effort }) };
}

export function delegationFields(
  parentRunId: RunId,
  prismRole: OrchestrationV2Subagent["prismRole"],
  requestedLane: OrchestrationV2Subagent["requestedLane"],
  selection: ModelSelection | undefined,
) {
  return {
    parentRunId,
    ...(prismRole === undefined ? {} : { prismRole }),
    ...(requestedLane === undefined ? {} : { requestedLane }),
    ...(prismRole === "worker" ? { lane: requestedLane ?? DEFAULT_PRISM_LANE } : {}),
    ...(selection === undefined ? {} : modelFields(selection)),
  };
}

type Dispatch = Extract<OrchestrationV2ServerCommand, { type: "message.dispatch" }>;

function attemptReason(command: Dispatch, ordinal: number) {
  if (command.forkPrismRetryOfRunId !== undefined) return "retry";
  if (command.usageLimitContinuationOfRunId !== undefined) return "recovery";
  if (
    command.restartContinuationOfRunId !== undefined ||
    command.manualContinuationOfRunId !== undefined ||
    command.delegatedCompletion !== undefined ||
    command.notification !== undefined
  )
    return "continuation";
  if (
    command.steerFollowUpOfRunId !== undefined ||
    (ordinal > 1 && command.scheduledTaskId === undefined)
  )
    return "follow_up";
  return "initial";
}

export function dispatchFields(command: Dispatch, selection: ModelSelection, ordinal: number) {
  const continuation = continuationRunFields(command);
  const retryOfRunId = continuation.forkPrismContinuationSourceRunId;
  const attempt = {
    ...modelFields(selection),
    attemptReason: attemptReason(command, ordinal),
    ...(retryOfRunId === undefined ? {} : { retryOfRunId }),
  } as const;
  return { attempt, run: { ...attempt, ...continuation } };
}
