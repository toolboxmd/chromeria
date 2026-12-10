import {
  type AuthEnvironmentScope,
  AuthOrchestrationReadScope,
  CommandId,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2Command,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type ProviderUserInputAnswers,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts";
import { isStreamingNoReplyPrefix, presentAssistantReply } from "@t3tools/shared/noReply";
import { deriveVoiceTurnItemRunFacts } from "./PromachosVoiceNarration.ts";
import * as Effect from "effect/Effect";
import * as SecureRandom from "effect/crypto/SecureRandom";

import { requiredScopesForRpcCall } from "../../auth/RpcAuthorization.ts";
import { turnItemsSinceContextBoundary } from "../../orchestration-v2/contextBoundary.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";

export interface PromachosVoiceToolCall {
  readonly id: string;
  readonly name: string;
  readonly args?: Readonly<Record<string, unknown>> | undefined;
}

export interface PromachosVoiceToolExecutionResult {
  readonly id: string;
  readonly name: string;
  readonly status: "completed" | "refused";
  readonly summary: string;
  readonly response: Readonly<Record<string, unknown>>;
}

function findActiveRun(runs: ReadonlyArray<OrchestrationV2Run>): OrchestrationV2Run | undefined {
  return runs.findLast(
    (run) => run.status === "running" || run.status === "waiting" || run.status === "preparing",
  );
}

function isPendingStatus(status: OrchestrationV2TurnItem["status"]): boolean {
  return status === "pending" || status === "running" || status === "waiting";
}

function formatDispatchFailure(error: {
  readonly message: string;
  readonly cause?: unknown;
}): string {
  if (typeof error.cause === "string" && error.cause.trim().length > 0) {
    return error.cause.trim();
  }
  if (error.cause instanceof Error && error.cause.message.trim().length > 0) {
    return error.cause.message.trim();
  }
  return error.message;
}

function normalizeAnswers(raw: unknown): ProviderUserInputAnswers | null {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return null;
  const result: Record<string, string | ReadonlyArray<string>> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (typeof value === "string") {
      result[key] = value;
    } else if (Array.isArray(value) && value.every((entry) => typeof entry === "string")) {
      result[key] = value;
    } else if (value !== null && value !== undefined) {
      result[key] = String(value);
    }
  }
  return Object.keys(result).length > 0 ? result : null;
}

function stringArg(args: Readonly<Record<string, unknown>> | undefined, key: string): string {
  const value = args?.[key];
  return typeof value === "string" ? value.trim() : "";
}

export const executePromachosVoiceToolCall = Effect.fn("PromachosVoice.executeToolCall")(
  function* (input: {
    readonly threadId: ThreadId;
    readonly sessionScopes: ReadonlyArray<AuthEnvironmentScope>;
    readonly initialKitText?: string | undefined;
    readonly call: PromachosVoiceToolCall;
  }): Effect.fn.Return<
    PromachosVoiceToolExecutionResult,
    never,
    Orchestrator.OrchestratorV2 | ProjectionStore.ProjectionStoreV2 | SecureRandom.SecureRandom
  > {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const random = yield* SecureRandom.SecureRandom;
    const { threadId, sessionScopes, call } = input;
    const args = call.args;

    const missingScopeForCommand = (
      command: OrchestrationV2Command,
    ): AuthEnvironmentScope | undefined =>
      requiredScopesForRpcCall(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, command).find(
        (scope) => !sessionScopes.includes(scope),
      );

    const refuseMissingScope = (
      requiredScope: AuthEnvironmentScope,
    ): PromachosVoiceToolExecutionResult => ({
      id: call.id,
      name: call.name,
      status: "refused",
      summary: `Session lacks required scope ${requiredScope}.`,
      response: {
        status: "refused",
        reason: "insufficient_scope",
        requiredScope,
        message: `This action requires the '${requiredScope}' permission scope, which this session does not have.`,
      },
    });

    const nextCommandId = (tag: string) =>
      random.uuidV4().pipe(
        Effect.orDie,
        Effect.map((id) => CommandId.make(`promachos-voice:${tag}:${id}`)),
      );

    switch (call.name) {
      case "send_message": {
        const text = stringArg(args, "text");
        if (text.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Empty message text rejected.",
            response: { status: "rejected", error: "text is required and must be non-empty." },
          };
        }
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        const commandId = yield* nextCommandId("send");
        const messageId = MessageId.make(`voice-msg:${yield* random.uuidV4().pipe(Effect.orDie)}`);
        const dispatchMode =
          activeRun !== undefined
            ? ({ type: "queue_after_active" } as const)
            : ({ type: "start_immediately" } as const);
        const shouldPrependKit =
          input.initialKitText !== undefined &&
          input.initialKitText.trim().length > 0 &&
          (records === null || records.runs.length === 0);
        const dispatchText = shouldPrependKit
          ? [input.initialKitText!.trim(), text].join("\n\n")
          : text;

        const command = {
          type: "message.dispatch",
          commandId,
          threadId,
          messageId,
          text: dispatchText,
          attachments: [],
          createdBy: "user",
          creationSource: "server",
          dispatchMode,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }

        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Message dispatch failed.",
            response: {
              status: "rejected",
              commandId,
              error: formatDispatchFailure(result.failure),
            },
          };
        }

        const runEvent = result.success.storedEvents.find(
          ({ event }) => event.type === "run.created" || event.type === "run.updated",
        );
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary:
            dispatchMode.type === "queue_after_active"
              ? "Queued message for thread agent."
              : "Started thread agent run.",
          response: {
            status: "accepted",
            commandId,
            messageId,
            sequence: result.success.sequence,
            dispatchMode: dispatchMode.type,
            runId: result.success.admittedRun?.runId ?? runEvent?.event.runId ?? null,
          },
        };
      }

      case "steer": {
        const text = stringArg(args, "text");
        if (text.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Empty steer text rejected.",
            response: { status: "rejected", error: "text is required and must be non-empty." },
          };
        }
        const urgent = args?.urgent === true;
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        if (activeRun === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "No active run to steer.",
            response: {
              status: "no_active_run",
              error: "No active run is currently running on this thread; use send_message instead.",
            },
          };
        }
        const commandId = yield* nextCommandId("steer");
        const messageId = MessageId.make(
          `voice-steer:${yield* random.uuidV4().pipe(Effect.orDie)}`,
        );
        const dispatchMode = urgent
          ? ({ type: "restart_active", targetRunId: activeRun.id } as const)
          : ({ type: "steer_active", targetRunId: activeRun.id } as const);

        const command = {
          type: "message.dispatch",
          commandId,
          threadId,
          messageId,
          text,
          attachments: [],
          createdBy: "user",
          creationSource: "server",
          deliveryIntent: urgent ? "restart" : "steer",
          dispatchMode,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }

        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Steer dispatch failed.",
            response: {
              status: "rejected",
              commandId,
              targetRunId: activeRun.id,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: urgent ? "Requested urgent restart with steer." : "Steered active run.",
          response: {
            status: "accepted",
            commandId,
            messageId,
            sequence: result.success.sequence,
            targetRunId: activeRun.id,
            dispatchMode: dispatchMode.type,
          },
        };
      }

      case "interrupt": {
        const reason = stringArg(args, "reason") || "Stopped by user during voice call";
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        if (activeRun === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "completed",
            summary: "No active run to interrupt.",
            response: { status: "no_active_run", runId: null },
          };
        }
        const commandId = yield* nextCommandId("interrupt");
        const command = {
          type: "thread.stop",
          commandId,
          threadId,
          reason,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }
        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Interrupt failed.",
            response: {
              status: "rejected",
              commandId,
              runId: activeRun.id,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: "Interrupted active run.",
          response: {
            status: "accepted",
            commandId,
            sequence: result.success.sequence,
            runId: activeRun.id,
          },
        };
      }

      case "get_status": {
        if (!sessionScopes.includes(AuthOrchestrationReadScope)) {
          return refuseMissingScope(AuthOrchestrationReadScope);
        }
        const records = yield* projections
          .getThreadRecords(threadId, ["runs", "turnItems", "runtimeRequests"])
          .pipe(Effect.orElseSucceed(() => null));
        if (records === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Thread not found.",
            response: { status: "error", error: "Thread not found." },
          };
        }
        const activeRun = findActiveRun(records.runs);
        const queuedRunsCount = records.runs.filter((run) => run.status === "queued").length;
        const visibleSinceBoundary = turnItemsSinceContextBoundary({
          runs: records.runs,
          turnItems: records.turnItems,
        }).turnItems;
        const runFacts = deriveVoiceTurnItemRunFacts(records.turnItems);
        let latestAssistantMessage: string | null = null;
        for (let index = visibleSinceBoundary.length - 1; index >= 0; index -= 1) {
          const item = visibleSinceBoundary[index]!;
          if (item.type !== "assistant_message") continue;
          if (item.streaming && isStreamingNoReplyPrefix(item.text)) continue;
          const facts = item.runId === null ? undefined : runFacts.get(item.runId);
          const hasAttachments = (item.attachments?.length ?? 0) > 0;
          const presented = presentAssistantReply(item.text, {
            streaming: item.streaming,
            runHasUser: facts?.runHasUser,
            runHasFailedSendToUser: facts?.runHasFailedSendToUser ?? false,
            hasAttachments,
          });
          if (presented.kind === "hidden") continue;
          if (presented.kind === "noReplyNote") {
            latestAssistantMessage = hasAttachments ? "No reply (sent attachments)." : "No reply";
            break;
          }
          const text = presented.text.trim();
          if (text.length === 0) continue;
          latestAssistantMessage = text.slice(0, 800);
          break;
        }
        const pendingUserInputRequests = records.turnItems
          .filter(
            (
              item,
            ): item is Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }> =>
              item.type === "user_input_request" && isPendingStatus(item.status),
          )
          .map((item) => ({
            requestId: item.requestId,
            questions: item.questions.map((q) => ({
              id: q.id,
              header: q.header,
              question: q.question,
              options: q.options.map((opt) => opt.label),
            })),
          }));
        const pendingApprovalRequests = records.turnItems
          .filter(
            (
              item,
            ): item is Extract<OrchestrationV2TurnItem, { readonly type: "approval_request" }> =>
              item.type === "approval_request" && isPendingStatus(item.status),
          )
          .map((item) => ({
            requestId: item.requestId,
            requestKind: item.requestKind,
            prompt: item.prompt ?? null,
            reason: item.reason ?? null,
            voiceApprovalAllowed: false,
            instruction:
              "Approval requests cannot be approved over voice; narrate this card and ask the user to tap Approve or Deny in chat.",
          }));

        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: activeRun ? `Run is ${activeRun.status}.` : "Thread is idle.",
          response: {
            status: "ok",
            threadTitle: records.thread.title,
            activeRun: activeRun
              ? {
                  runId: activeRun.id,
                  status: activeRun.status,
                  ordinal: activeRun.ordinal,
                }
              : null,
            queuedRunsCount,
            latestAssistantMessage,
            pendingUserInputRequests,
            pendingApprovalRequests,
          },
        };
      }

      case "answer_request": {
        const rawRequestId = stringArg(args, "requestId");
        if (rawRequestId.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Missing requestId.",
            response: {
              status: "refused",
              reason: "missing_request_id",
              error: "requestId is required.",
            },
          };
        }
        const requestId = RuntimeRequestId.make(rawRequestId);
        const records = yield* projections
          .getThreadRecords(threadId, ["turnItems", "runtimeRequests"])
          .pipe(Effect.orElseSucceed(() => null));
        if (records === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Thread not found.",
            response: { status: "refused", reason: "thread_not_found", error: "Thread not found." },
          };
        }

        // Explicitly refuse any approval_request (checked via both runtimeRequests and turnItems).
        const runtimeRequest = records.runtimeRequests.find((req) => req.id === requestId);
        const approvalItem = records.turnItems.find(
          (item) => item.type === "approval_request" && item.requestId === requestId,
        );
        if (
          approvalItem !== undefined ||
          (runtimeRequest !== undefined && runtimeRequest.kind !== "user_input")
        ) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Refused approval_request over voice.",
            response: {
              status: "refused",
              reason: "approval_requires_chat_confirmation",
              requestId,
              message:
                "Approval requests cannot be approved or denied over voice. Tell the user what needs approval and ask them to tap Approve or Deny on the approval card in chat.",
            },
          };
        }

        const userInputItem = records.turnItems.find(
          (
            item,
          ): item is Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }> =>
            item.type === "user_input_request" && item.requestId === requestId,
        );
        if (userInputItem === undefined || !isPendingStatus(userInputItem.status)) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Pending user_input_request not found.",
            response: {
              status: "refused",
              reason: "request_not_pending_user_input",
              requestId,
              message: "No pending user_input_request was found for this requestId.",
            },
          };
        }

        const answers = normalizeAnswers(args?.answers);
        if (answers === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Invalid answers payload.",
            response: {
              status: "refused",
              reason: "invalid_answers",
              requestId,
              message: "answers must be a non-empty map of questionId to answer string(s).",
            },
          };
        }

        const commandId = yield* nextCommandId("answer-request");
        const command = {
          type: "runtime-request.respond",
          commandId,
          threadId,
          requestId,
          answers,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }
        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Failed to submit answer.",
            response: {
              status: "rejected",
              commandId,
              requestId,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: "Submitted answer to pending question.",
          response: {
            status: "accepted",
            commandId,
            sequence: result.success.sequence,
            requestId,
          },
        };
      }

      default:
        return {
          id: call.id,
          name: call.name,
          status: "refused",
          summary: `Unknown tool ${call.name}.`,
          response: {
            status: "refused",
            error: `Unknown tool: ${call.name}`,
          },
        };
    }
  },
);
