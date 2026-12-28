import { CommandId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { purposeSelectionOf, purposeScopesEqual } from "@t3tools/contracts/executionPurpose";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import {
  CurrentRequest,
  linkPurposeCommandPrefix,
  type LinkPurposeAttempt,
  McpRequestReceipts,
} from "./McpRequestReceipts.ts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  PurposeAdmissionError,
  purposeAfterAgentLink,
  type AgentLinkChange,
} from "../orchestration-v2/ExecutionPurpose.ts";
import {
  ThreadManagementService,
  type ThreadManagementServiceShape,
} from "../orchestration-v2/ThreadManagementService.ts";
import { newCommandId } from "./threadAccess.ts";
import { McpInvocationContext } from "./McpInvocationContext.ts";

const purposeFailure = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });

export const withAgentLinkLock = Effect.fn("Mcp.withAgentLinkLock")(function* <A, E, R>(
  target: ThreadId | undefined,
  effect: Effect.Effect<A, E, R>,
) {
  const caller = yield* McpInvocationContext;
  const id = target ?? caller.thread?.threadId;
  if (id === undefined) return yield* effect;
  return yield* (yield* ThreadManagementService).withAgentLinkLock(id, effect);
});

export const linkReceipts = Effect.gen(function* () {
  const owner = yield* Effect.serviceOption(McpRequestReceipts);
  if (Option.isNone(owner))
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "The durable link receipt is unavailable.",
    });
  return owner.value;
});

/** A short target depends on the project's current remote. Bind its resolved identity before writing. */
export const resolveKeyedLinkTarget = Effect.fn("Mcp.resolveKeyedLinkTarget")(function* <A, E, R>(
  threadId: ThreadId,
  resolve: Effect.Effect<A, E, R>,
) {
  const request = yield* CurrentRequest;
  const caller = yield* McpInvocationContext;
  if (!request || caller.client !== undefined || caller.thread?.threadId !== threadId)
    return yield* resolve;
  const owner = yield* linkReceipts;
  const identity = yield* owner.identify(
    caller,
    "agent-link-target",
    { operation: request.id },
    request.id,
  );
  const prior = yield* owner.replay<A>(identity);
  if (Option.isSome(prior)) return prior.value;
  const value = yield* resolve;
  return yield* owner.sqlMutation(identity, Effect.succeed(value));
});

/** Reserve before writing the link, then confirm after purpose is applied. */
export const resumeLinkPurpose = Effect.fn("Mcp.resumeLinkPurpose")(function* (
  threadId: ThreadId,
  previouslyApplied: boolean,
  change: AgentLinkChange | "link-pr",
) {
  const request = yield* CurrentRequest;
  const caller = yield* McpInvocationContext;
  if (!request || caller.client !== undefined || caller.thread?.threadId !== threadId)
    return { pending: true, finish: Effect.void, unlinkUrl: null };
  const owner = yield* linkReceipts;
  let attempt: LinkPurposeAttempt = { type: "replay" };
  if (!previouslyApplied) {
    const thread = yield* (yield* ThreadManagementService)
      .getThreadShell(threadId)
      .pipe(Effect.mapError(purposeFailure));
    const scope = purposeSelectionOf(thread ?? {}).scope;
    // A competing writer can supply the retained PR URL during dispatch.
    attempt = {
      type: "apply",
      needsPurpose:
        change === "link-pr"
          ? scope.type === "unscoped"
          : !purposeScopesEqual(scope, purposeAfterAgentLink(scope, change)),
      unlinkUrl: change !== "link-pr" && change.type === "unlink" ? change.urls[0] : undefined,
    };
  }
  const phase = yield* owner.linkPurposePhase(request, attempt);
  return {
    pending: phase.pending,
    unlinkUrl: phase.unlinkUrl,
    finish: owner.sqlMutation(phase.identity, Effect.succeed(true)),
  };
});

const isPurposeAdmissionError = Schema.is(PurposeAdmissionError);

export const updateAgentLinkPurpose = Effect.fn("Mcp.updateAgentLinkPurpose")(function* (
  threads: Pick<ThreadManagementServiceShape, "dispatch" | "getThreadShell">,
  threadId: ThreadId,
  change: AgentLinkChange | ((thread: OrchestrationV2ThreadShell) => AgentLinkChange),
) {
  const caller = yield* McpInvocationContext;
  if (caller.client !== undefined || caller.thread?.threadId !== threadId) return;
  const request = yield* CurrentRequest;
  const update = Effect.gen(function* () {
    const thread = yield* threads.getThreadShell(threadId);
    if (thread === null) return;
    const selection = purposeSelectionOf(thread);
    const scope = purposeAfterAgentLink(
      selection.scope,
      typeof change === "function" ? change(thread) : change,
    );
    if (purposeScopesEqual(scope, selection.scope)) return;
    yield* threads.dispatch({
      type: "thread.metadata.update",
      threadId,
      commandId:
        request === undefined
          ? yield* newCommandId()
          : CommandId.make(`${linkPurposeCommandPrefix(request)}${selection.revision}`),
      purposeSelection: { expectedRevision: selection.revision, scope },
    });
  });
  yield* update.pipe(
    Effect.catchIf(
      (error) =>
        error._tag === "OrchestratorDispatchError" &&
        isPurposeAdmissionError(error.cause) &&
        error.cause.reason === "selection_changed",
      () => update,
    ),
    Effect.mapError(purposeFailure),
  );
});
