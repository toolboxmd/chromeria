import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type ExecutionPurpose,
  type ExecutionPurposeScope,
  LEGACY_EXECUTION_PURPOSE,
  executionPurposeOf,
  normalizeTrackingReference,
  type PurposeIntent,
  PurposeSelection,
  purposeScopeLabel,
  trackingReferenceForLink,
  trackingReferenceUrl,
  purposeScopesEqual,
  purposeScopesJoinable,
  purposeSelectionOf,
} from "@t3tools/contracts/executionPurpose";
import type {
  OrchestrationV2Subagent,
  OrchestrationV2Run,
  OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export class PurposeAdmissionError extends Schema.TaggedError<PurposeAdmissionError>()(
  "PurposeAdmissionError",
  {
    currentSelection: Schema.optional(PurposeSelection),
    reason: Schema.Literals([
      "selection_changed",
      "inherit_source_missing",
      "target_missing",
      "target_mismatch",
      "delegated_launch_missing",
      "remote_launch_mismatch",
      "intent_reused",
      "worker_reference_required",
    ]),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "selection_changed":
        return this.currentSelection === undefined
          ? "The purpose selection changed. Refresh it before sending."
          : `The purpose selection changed to ${purposeScopeLabel(this.currentSelection.scope)} (revision ${this.currentSelection.revision}). Refresh it before sending.`;
      case "inherit_source_missing":
        return "Purpose inheritance requires the exact owning execution.";
      case "target_missing":
        return "There is no active run to steer or restart.";
      case "target_mismatch":
        return "The asserted purpose differs from the target run's immutable purpose.";
      case "delegated_launch_missing":
        return "The original delegated launch has no validated purpose evidence.";
      case "remote_launch_mismatch":
        return "The continuation does not match the original remote purpose launch.";
      case "intent_reused":
        return "This command id was already admitted with a different purpose intent.";
      case "worker_reference_required":
        return 'Starting a worker requires an Issue or PR reference when the calling run has none. Pass purposeIntent: { version: 1, intent: { type: "reference", reference: { host, repository, kind, number } } }.';
    }
  }
}

export function normalizePurposeScope(scope: ExecutionPurposeScope): ExecutionPurposeScope {
  return scope.type === "single"
    ? { type: "single", reference: normalizeTrackingReference(scope.reference) }
    : scope;
}

export interface AgentLinkChange {
  readonly type: "link" | "unlink";
  readonly urls: ReadonlyArray<string>;
}

export function purposeAfterAgentLink(
  scope: ExecutionPurposeScope,
  change: AgentLinkChange,
): ExecutionPurposeScope {
  if (change.type === "unlink") {
    return scope.type === "single" && change.urls.includes(trackingReferenceUrl(scope.reference))
      ? { type: "unscoped", reason: "deliberate" }
      : scope;
  }
  if (change.urls.length !== 1 || (scope.type === "single" && scope.reference.kind === "issue"))
    return scope;
  const url = change.urls[0]!;
  const reference = trackingReferenceForLink(url);
  if (reference === null) return scope;
  return scope.type === "unscoped" || reference.kind === "issue"
    ? { type: "single", reference }
    : scope;
}

/** Resolve caller intent before capability-based delivery can join an active run. */
export const resolvePurposeIntent = Effect.fnUntraced(function* (input: {
  readonly intent?: PurposeIntent | undefined;
  readonly selection?: PurposeSelection | undefined;
  readonly inherited?: ExecutionPurpose | undefined;
  readonly target?: ExecutionPurpose | undefined;
}) {
  const choice = input.intent?.intent;
  let purpose: ExecutionPurpose;
  let select: ExecutionPurposeScope | undefined;
  switch (choice?.type) {
    case undefined:
      purpose = LEGACY_EXECUTION_PURPOSE;
      break;
    case "reference":
      select = { type: "single", reference: normalizeTrackingReference(choice.reference) };
      purpose = { version: 1, scope: select, provenance: { type: "declared" } };
      break;
    case "unscoped":
      select = { type: "unscoped", reason: "deliberate" };
      purpose = { version: 1, scope: select, provenance: { type: "declared" } };
      break;
    case "selection": {
      const selection = purposeSelectionOf({ purposeSelection: input.selection });
      if (selection.revision !== choice.expectedRevision) {
        return yield* new PurposeAdmissionError({
          reason: "selection_changed",
          currentSelection: selection,
        });
      }
      purpose = {
        version: 1,
        scope: selection.scope,
        provenance: { type: "selection", revision: selection.revision },
      };
      break;
    }
    case "inherit":
      if (input.inherited === undefined) {
        return yield* new PurposeAdmissionError({ reason: "inherit_source_missing" });
      }
      purpose = input.inherited;
      break;
    case "target":
      if (input.target === undefined) {
        return yield* new PurposeAdmissionError({ reason: "target_missing" });
      }
      purpose = input.target;
      break;
  }
  if (input.target !== undefined) {
    if (choice !== undefined && !purposeScopesJoinable(purpose.scope, input.target.scope)) {
      return yield* new PurposeAdmissionError({ reason: "target_mismatch" });
    }
    purpose = input.target;
    select = undefined;
  }
  return { purpose, select };
});

/**
 * Every delegation entry point resolves here. Omitted intent, and explicit
 * inherit while a finished run's native subagent is still running, records
 * unknown_cause for a deliberately unscoped parent. Workers can require one
 * Issue or PR reference.
 */
export const resolveDelegatedPurposeIntent = Effect.fnUntraced(function* (input: {
  readonly intent: PurposeIntent | undefined;
  readonly selection: PurposeSelection | undefined;
  readonly parentThreadId: ThreadId;
  readonly parentRun: Pick<OrchestrationV2Run, "id" | "purpose">;
  readonly nativeSubagents?:
    | ReadonlyArray<Pick<OrchestrationV2Subagent, "origin" | "status" | "runId">>
    | undefined;
  readonly requireReference?: boolean | undefined;
}) {
  if (
    input.requireReference === true &&
    input.intent !== undefined &&
    input.intent.intent.type !== "reference" &&
    input.intent.intent.type !== "inherit"
  ) {
    return yield* new PurposeAdmissionError({ reason: "worker_reference_required" });
  }
  const parentScope = executionPurposeOf(input.parentRun).scope;
  // Claude keeps the agent as a provider-native subagent of the run that started it.
  const finishedRunNativeSubagent =
    input.intent?.intent.type === "inherit" &&
    parentScope.type === "unscoped" &&
    parentScope.reason === "deliberate" &&
    input.nativeSubagents?.some(
      (task) =>
        task.origin === "provider_native" &&
        (task.status === "running" || task.status === "pending") &&
        task.runId !== null &&
        task.runId !== input.parentRun.id,
    ) === true;
  const inheritedScope: ExecutionPurposeScope =
    finishedRunNativeSubagent ||
    (input.intent === undefined &&
      parentScope.type === "unscoped" &&
      parentScope.reason === "deliberate")
      ? { type: "unscoped", reason: "unknown_cause" }
      : parentScope;
  const resolved = yield* resolvePurposeIntent({
    intent: input.intent ?? { version: 1, intent: { type: "inherit" } },
    selection: input.selection,
    inherited: {
      version: 1,
      scope: inheritedScope,
      provenance: { type: "parent_run", threadId: input.parentThreadId, runId: input.parentRun.id },
    },
  });
  if (input.requireReference === true && resolved.purpose.scope.type !== "single") {
    return yield* new PurposeAdmissionError({ reason: "worker_reference_required" });
  }
  return resolved;
});

/** Validated system causes keep one owner only when every cause agrees. */
export function purposeFromCauses(
  causes: ReadonlyArray<ExecutionPurpose | undefined>,
  operationIds: ReadonlyArray<string>,
  type: "native_operation" | "delegated_completion" = "native_operation",
): ExecutionPurpose {
  let scope: ExecutionPurposeScope = { type: "unscoped", reason: "unknown_cause" };
  const first = causes[0];
  if (first !== undefined && causes.length > 0) {
    scope = first.scope;
    for (const cause of causes) {
      if (cause === undefined) {
        scope = { type: "unscoped", reason: "unknown_cause" };
        break;
      }
      if (!purposeScopesEqual(first.scope, cause.scope))
        scope = { type: "unscoped", reason: "mixed" };
    }
  }
  return {
    version: 1,
    scope,
    provenance: { type, operationIds },
  };
}

/** A question wake follows its exact request node, including human follow-ups in a delegated job. */
export const purposeForRuntimeRequest = Effect.fnUntraced(function* (
  threadId: ThreadId,
  request: OrchestrationV2RuntimeRequest,
) {
  const projections = yield* ProjectionStoreV2;
  const { nodes } = yield* projections.getThreadRecords(threadId, ["nodes"], {
    nodeIds: [request.nodeId],
  });
  const runId = nodes[0]?.runId;
  const run = runId == null ? undefined : yield* projections.getRun(threadId, runId);
  return run === undefined
    ? purposeFromCauses([undefined], [request.id])
    : {
        version: 1 as const,
        scope: executionPurposeOf(run).scope,
        provenance: { type: "source_run" as const, threadId, runId: run.id },
      };
});
