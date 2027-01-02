import { routineSpan } from "@t3tools/shared/observability";
import type { CommandId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2Command,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import * as Option from "effect/Option";
import * as Effect from "effect/Effect";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { ForkCommitGuardRejected, type ForkCommitPlan } from "./ForkCommitPlan.ts";

export type RetirementThread = Pick<
  OrchestrationV2AppThread,
  "id" | "lineage" | "forkRetirement" | "forkResumedRetirements" | "takenOver"
>;
export type RetirementState = {
  readonly tokens: ReadonlyArray<CommandId>;
  readonly retired: boolean;
  readonly complete: boolean;
};

/**
 * Missing ancestors are distinct from retirement; no unknown token is ever acknowledged. A Stop
 * from before a captain took a thread over reaches neither that thread nor what works for it.
 */
export function retirementState(
  thread: RetirementThread,
  ancestors: ReadonlyMap<ThreadId, RetirementThread>,
): RetirementState {
  const tokens: CommandId[] = [];
  const seen = new Set<ThreadId>();
  let current: RetirementThread | undefined = thread;
  let complete = true;
  let takenOverAt = -Infinity;
  while (current !== undefined) {
    if (seen.has(current.id)) {
      complete = false;
      break;
    }
    seen.add(current.id);
    const stop = current.forkRetirement;
    // An undated Stop is older than captains.
    if (stop !== undefined && (stop.at ? Date.parse(stop.at) : 0) >= takenOverAt)
      tokens.push(stop.token);
    if (
      current.lineage.relationshipToParent !== "subagent" ||
      current.lineage.parentThreadId === null
    )
      break;
    if (current.takenOver != null)
      takenOverAt = Math.max(takenOverAt, Date.parse(current.takenOver.at));
    current = ancestors.get(current.lineage.parentThreadId);
    if (current === undefined) complete = false;
  }
  return {
    tokens: [...new Set(tokens)],
    retired: tokens.some((token) => !thread.forkResumedRetirements?.includes(token)),
    complete,
  };
}

/** Whether a Stop on the thread itself still holds; a propagated one is recorded there as well. */
export const isStoppedThread = (thread: RetirementThread) =>
  retirementState(thread, new Map()).retired;

const readRetirementChain = Effect.fn("childThreads.readRetirementChain", {
  attributes: routineSpan,
})(function* (threadId: ThreadId) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const thread = yield* projections.getThread(threadId);
  const ancestors = new Map<ThreadId, RetirementThread>();
  let current = thread;
  const seen = new Set<ThreadId>([thread.id]);
  while (
    current.lineage.relationshipToParent === "subagent" &&
    current.lineage.parentThreadId !== null
  ) {
    const parentId = current.lineage.parentThreadId;
    if (seen.has(parentId)) break;
    seen.add(parentId);
    const parent = yield* projections
      .getThread(parentId)
      .pipe(
        Effect.asSome,
        Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeedNone }),
      );
    if (parent._tag === "None") break;
    current = parent.value;
    ancestors.set(current.id, current);
  }
  return { thread, ancestors };
});

/** A retired thread parks its children's completion wakes until resume, so
 * only their live work, not the parked wake, keeps its own task open. */
export function withoutParkedCompletions<
  T extends {
    readonly subagents: ReadonlyArray<Pick<OrchestrationV2Subagent, "status">>;
  },
>(records: T, state: RetirementState): T {
  if (!state.retired && state.complete) return records;
  return {
    ...records,
    subagents: records.subagents.filter((task) => isOrchestrationV2WorkActive(task.status)),
  };
}

export const readRetirementState = Effect.fn("childThreads.readRetirementState", {
  attributes: routineSpan,
})(function* (threadId: ThreadId) {
  const { thread, ancestors } = yield* readRetirementChain(threadId);
  return retirementState(thread, ancestors);
});

/** Lock these owners from the root down before consuming work whose eligibility they own. */
export const readRetirementThreadIds = Effect.fn("childThreads.readRetirementThreadIds")(function* (
  threadId: ThreadId,
) {
  const { thread, ancestors } = yield* readRetirementChain(threadId);
  return [thread.id, ...ancestors.keys()].toReversed();
});

export const isThreadRetired = Effect.fn("childThreads.isThreadRetired")(function* (
  threadId: ThreadId,
) {
  const state = yield* readRetirementState(threadId);
  return state.retired || !state.complete;
});

export function explicitMessage(
  command: Extract<OrchestrationV2Command, { type: "message.dispatch" }>,
) {
  return (
    (command.creationSource === "mcp" ||
      ((command.creationSource === "web" || command.creationSource === "mobile") &&
        command.createdBy === "user")) &&
    command.notification === undefined &&
    command.delegatedCompletion === undefined &&
    command.usageLimitContinuationOfRunId === undefined &&
    command.restartContinuationOfRunId === undefined
  );
}
export function humanMessage(
  command: Extract<OrchestrationV2Command, { type: "message.dispatch" }>,
) {
  return (
    explicitMessage(command) &&
    command.createdBy === "user" &&
    (command.creationSource === "web" || command.creationSource === "mobile")
  );
}

/** The constructor captures immutable admission data only, resolves projection inside the transaction. */
/** Stop disarms auto-resume, so an armed request on a Stopped thread was re-armed after it. */
export function armedAfterStop(
  thread: Pick<OrchestrationV2AppThread, "limitRecovery">,
  requestId: CommandId | undefined,
) {
  return (
    requestId !== undefined &&
    thread.limitRecovery?.autoResume === true &&
    thread.limitRecovery.requestId === requestId
  );
}

export function retirementAdmission(input: {
  readonly threadId: ThreadId;
  readonly expectedTokens?: ReadonlyArray<CommandId>;
  readonly resume?: boolean;
  readonly humanOverride?: boolean;
  readonly admittedHumanRunId?: RunId;
  readonly limitRecoveryRequestId?: CommandId;
  readonly heldProviderWake?: true | undefined;
}): ForkCommitPlan {
  return {
    guards: [
      Effect.gen(function* () {
        const state = yield* readRetirementState(input.threadId).pipe(
          Effect.mapError(
            (cause) =>
              new ForkCommitGuardRejected({
                cause,
                threadId: input.threadId,
                kind: "storage_failure",
              }),
          ),
        );
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const thread = yield* projections.getThread(input.threadId).pipe(
          Effect.mapError(
            (cause) =>
              new ForkCommitGuardRejected({
                cause,
                threadId: input.threadId,
                kind: "storage_failure",
              }),
          ),
        );
        const admittedHuman =
          input.admittedHumanRunId !== undefined &&
          thread.forkLineageOverride?.runId === input.admittedHumanRunId;
        if (!state.complete && !input.humanOverride && !admittedHuman)
          return yield* new ForkCommitGuardRejected({
            threadId: input.threadId,
            kind: "lineage_incomplete",
          });
        if (
          input.expectedTokens !== undefined &&
          (state.tokens.length !== input.expectedTokens.length ||
            state.tokens.some((token) => !input.expectedTokens?.includes(token)))
        )
          return yield* new ForkCommitGuardRejected({
            threadId: input.threadId,
            kind: "state_conflict",
          });
        if (
          state.retired &&
          !input.resume &&
          !input.heldProviderWake &&
          !armedAfterStop(thread, input.limitRecoveryRequestId)
        )
          return yield* new ForkCommitGuardRejected({ threadId: input.threadId, kind: "retired" });
      }),
    ],
    mutations: [],
  };
}

export type PropagatedStop = {
  readonly ancestorThreadId: ThreadId;
  readonly originalToken: CommandId;
};

/** A delayed internal Stop cannot revoke a later explicit admission or replace a newer Stop. */
export function propagatedStopAdmission(
  threadId: ThreadId,
  provenance: PropagatedStop,
): ForkCommitPlan {
  return {
    guards: [
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const ancestor = yield* projections
          .getThread(provenance.ancestorThreadId)
          .pipe(
            Effect.asSome,
            Effect.catchTags({ ProjectionStoreThreadNotFoundError: () => Effect.succeedNone }),
          );
        const child = yield* projections.getThread(threadId);
        const state = yield* readRetirementState(threadId);
        if (
          Option.isNone(ancestor) ||
          ancestor.value.forkRetirement?.token !== provenance.originalToken ||
          !state.tokens.includes(provenance.originalToken) ||
          child.forkResumedRetirements?.includes(provenance.originalToken)
        )
          return "accept_noop" as const;
      }).pipe(
        Effect.mapError(
          (cause) => new ForkCommitGuardRejected({ cause, threadId, kind: "storage_failure" }),
        ),
      ),
    ],
    mutations: [],
  };
}

export function subagentDescendants(
  threadId: ThreadId,
  threads: ReadonlyArray<Pick<RetirementThread, "id" | "lineage">>,
): ReadonlyArray<ThreadId> {
  const found = new Set<ThreadId>([threadId]);
  let added = true;
  while (added) {
    added = false;
    for (const thread of threads) {
      if (
        thread.lineage.relationshipToParent === "subagent" &&
        thread.lineage.parentThreadId !== null &&
        found.has(thread.lineage.parentThreadId) &&
        !found.has(thread.id)
      ) {
        found.add(thread.id);
        added = true;
      }
    }
  }
  found.delete(threadId);
  return [...found];
}
