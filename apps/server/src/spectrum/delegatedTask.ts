import { EventId, NodeId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import type { OrchestratorMcpRecoveryWait } from "@t3tools/contracts/orchestratorMcp";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as Context from "effect/Context";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { followRunDetailed } from "../scheduledTaskChecks/handoff.ts";
import { memberOf, type SpectrumState } from "./state.ts";
import { readSpectrum } from "./store.ts";

export type SpectrumTaskOutcome = "completed" | "failed" | "cancelled";

export const spectrumTaskId = (state: Pick<SpectrumState, "threadId">) =>
  NodeId.make(`${state.threadId}:task`);

export function formatRecoveryWaitSummary(
  waits: ReadonlyArray<OrchestratorMcpRecoveryWait>,
): string {
  const describe = (wait: OrchestratorMcpRecoveryWait) =>
    wait.reason === "reset"
      ? `${wait.label} waiting on usage-limit recovery (${wait.resetAt !== null ? `resets at ${wait.resetAt}` : "reset time unavailable"})`
      : `${wait.label} waiting on retry recovery`;
  return `Waiting on Prism recovery: ${waits.map(describe).join("; ")}.`;
}

export function formatRecoveryCallerNotice(wait: OrchestratorMcpRecoveryWait): string {
  const timing = wait.resetAt !== null ? `resets at ${wait.resetAt}` : "reset time unavailable";
  return `Spectrum is waiting on Prism usage-limit recovery for ${wait.label} (${timing}). Spectrum will continue automatically after reset; call task_cancel (or Stop) if you do not want to wait.`;
}

/** Exposes active Spectrum participant recovery waits to `task_status` without coupling MCP to Spectrum internals. */
export class SpectrumMcpStatus extends Context.Reference<{
  readonly recoveryWaits: (
    threadId: ThreadId,
  ) => Effect.Effect<ReadonlyArray<OrchestratorMcpRecoveryWait>>;
}>("t3/spectrum/McpStatus", {
  defaultValue: () => ({
    recoveryWaits: () => Effect.succeed([]),
  }),
}) {}

export const statusLayer = Layer.effect(
  SpectrumMcpStatus,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    return {
      recoveryWaits: Effect.fn("Spectrum.recoveryWaits")(function* (threadId: ThreadId) {
        return yield* Effect.gen(function* () {
          const found = yield* readSpectrum(threadId);
          if (Option.isNone(found)) return [] as ReadonlyArray<OrchestratorMcpRecoveryWait>;
          const state = found.value;
          if (state.status !== "active" || state.round === null)
            return [] as ReadonlyArray<OrchestratorMcpRecoveryWait>;
          const waits: Array<OrchestratorMcpRecoveryWait> = [];
          for (const slot of state.round.slots) {
            if (slot.runId === null || slot.replyIds !== null) continue;
            const end = yield* followRunDetailed(slot.runId);
            if (end.kind === "waiting" && end.pendingRecovery !== null) {
              waits.push({
                threadId: slot.threadId,
                label: memberOf(state, slot.threadId)?.label ?? slot.threadId,
                runId: end.pendingRecovery.runId,
                reason: end.pendingRecovery.reason,
                resetAt: end.pendingRecovery.resetAt,
              });
            }
          }
          return waits as ReadonlyArray<OrchestratorMcpRecoveryWait>;
        }).pipe(
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.orElseSucceed(() => [] as ReadonlyArray<OrchestratorMcpRecoveryWait>),
        );
      }),
    };
  }),
);

/**
 * The caller's row for an agent-started Spectrum. It has no completion delivery:
 * the report's own dispatch is the caller's only wake.
 */
export function spectrumTaskRow(input: {
  readonly state: SpectrumState;
  readonly caller: OrchestrationV2AppThread;
  readonly parentNodeId: NodeId | null;
  readonly driver: ProviderDriverKind;
  readonly selection: ModelSelection;
  readonly title: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2Subagent {
  const id = spectrumTaskId(input.state);
  return {
    id,
    threadId: input.caller.id,
    runId: input.state.callerRunId,
    // A caller between runs has no node; the row then roots at itself.
    parentNodeId: input.parentNodeId ?? id,
    origin: "app_owned",
    createdBy: "agent",
    driver: input.driver,
    providerInstanceId: input.selection.instanceId,
    providerThreadId: null,
    childThreadId: input.state.threadId,
    nativeTaskRef: null,
    prompt: input.state.question,
    title: input.title,
    model: null,
    status: "running",
    result: null,
    startedAt: input.now,
    completedAt: null,
    updatedAt: input.now,
  };
}

export const spectrumTaskEvent = (
  task: OrchestrationV2Subagent,
  key: string,
  now: DateTime.Utc,
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`${key}:spectrum:task`),
  type: "subagent.updated",
  threadId: task.threadId,
  ...(task.runId === null ? {} : { runId: task.runId }),
  nodeId: task.id,
  driver: task.driver,
  providerInstanceId: task.providerInstanceId,
  occurredAt: now,
  payload: task,
});

/**
 * Every Spectrum transition that makes or clears a report mirrors it here, in
 * the same commit. Terminal rows always carry a result: task_status reads a
 * terminal status only beside one.
 */
export const spectrumTaskUpdate = Effect.fn("Spectrum.taskUpdate")(function* (
  state: SpectrumState,
  update:
    | { readonly status: SpectrumTaskOutcome; readonly result: string }
    | { readonly status: "running" },
  key: string,
  now: DateTime.Utc,
) {
  if (state.delegatedTaskId === null) return [];
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const { subagents } = yield* projections.getThreadRecords(state.callerThreadId, ["subagents"]);
  const task = subagents.find(
    (candidate) =>
      candidate.id === state.delegatedTaskId &&
      candidate.origin === "app_owned" &&
      candidate.childThreadId === state.threadId,
  );
  if (task === undefined) return [];
  const terminal = update.status !== "running";
  return [
    spectrumTaskEvent(
      {
        ...task,
        status: update.status,
        result: terminal ? update.result : null,
        completedAt: terminal ? now : null,
        updatedAt: now,
      },
      key,
      now,
    ),
  ];
});
