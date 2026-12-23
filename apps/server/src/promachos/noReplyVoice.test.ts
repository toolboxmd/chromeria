import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { MessageId, ProjectId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { NO_REPLY_MARKER } from "@t3tools/shared/noReply";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  createNarrationState,
  formatThreadEventForNarration,
} from "./voice/PromachosVoiceNarration.ts";
import { buildPromachosVoiceSystemInstruction } from "./voice/PromachosVoicePrompt.ts";
import { executePromachosVoiceToolCall } from "./voice/PromachosVoiceTools.ts";

describe("Promachos voice readers of quiet replies", () => {
  const threadId = ThreadId.make("thread-voice-no-reply");
  const now = DateTime.makeUnsafe("2026-12-10T12:00:00.000Z");

  const makeTurnItem = (
    overrides: {
      readonly id: TurnItemId;
      readonly runId: RunId | null;
      readonly ordinal: number;
    } & (
      | {
          readonly type: "user_message";
          readonly createdBy: "user" | "agent" | "system";
          readonly text: string;
        }
      | {
          readonly type: "assistant_message";
          readonly text: string;
          readonly noReply?: true;
          readonly streaming: boolean;
          readonly status?: "running" | "completed";
          readonly attachments?: ReadonlyArray<{
            readonly type: "image";
            readonly id: string;
            readonly name: string;
            readonly mimeType: string;
            readonly sizeBytes: number;
          }>;
        }
      | {
          readonly type: "dynamic_tool";
          readonly toolName: string;
          readonly status: "running" | "completed" | "failed" | "cancelled";
          readonly output?: unknown;
        }
      | {
          readonly type: "error";
          readonly status: "completed" | "failed";
          readonly failure: Extract<OrchestrationV2TurnItem, { readonly type: "error" }>["failure"];
        }
    ),
  ): OrchestrationV2TurnItem => {
    const base = {
      threadId,
      runId: overrides.runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: overrides.ordinal,
      title: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    };
    if (overrides.type === "user_message") {
      return {
        ...base,
        id: overrides.id,
        status: "completed",
        type: "user_message",
        createdBy: overrides.createdBy,
        creationSource: "web",
        messageId: MessageId.make(`msg-${overrides.id}`),
        inputIntent: "turn_start",
        text: overrides.text,
        attachments: [],
      };
    }
    if (overrides.type === "error") {
      return {
        ...base,
        id: overrides.id,
        status: overrides.status,
        type: "error",
        failure: overrides.failure,
      };
    }
    if (overrides.type === "dynamic_tool") {
      return {
        ...base,
        id: overrides.id,
        status: overrides.status,
        type: "dynamic_tool",
        toolName: overrides.toolName,
        input: {},
        ...(overrides.output === undefined ? {} : { output: overrides.output }),
      } as OrchestrationV2TurnItem;
    }
    return {
      ...base,
      id: overrides.id,
      status: overrides.status ?? "completed",
      type: "assistant_message",
      messageId: MessageId.make(`msg-${overrides.id}`),
      text: overrides.text,
      ...(overrides.noReply ? { noReply: true as const } : {}),
      streaming: overrides.streaming,
      ...(overrides.attachments ? { attachments: overrides.attachments } : {}),
    };
  };

  const makeRunStatusEvent = (
    sequence: number,
    runId: RunId,
    status: "waiting" | "running" | "completed" | "failed",
  ) => ({
    sequence,
    commandId: null,
    event: {
      id: `ev-${sequence}` as never,
      type: "run.updated" as const,
      threadId,
      occurredAt: now,
      payload: {
        id: runId,
        threadId,
        ordinal: sequence,
        provider: "codex",
        status,
        requestedAt: now,
        startedAt: now,
        completedAt: status === "completed" ? now : null,
        updatedAt: now,
        userMessageId: null,
        failure: null,
      } as never,
    },
  });

  const makeRunCompletedEvent = (sequence: number, runId: RunId) =>
    makeRunStatusEvent(sequence, runId, "completed");

  const makeTurnItemEvent = (sequence: number, item: OrchestrationV2TurnItem) => ({
    sequence,
    commandId: null,
    event: {
      id: `ev-${sequence}` as never,
      type: "turn-item.updated" as const,
      threadId,
      occurredAt: now,
      payload: item,
    },
  });

  const reply = (
    sequence: number,
    runId: RunId,
    text: string,
    options: { readonly noReply?: true; readonly attachments?: true } = {},
  ) =>
    makeTurnItemEvent(
      sequence,
      makeTurnItem({
        id: TurnItemId.make(`item-${sequence}`),
        runId,
        ordinal: sequence,
        type: "assistant_message",
        text,
        streaming: false,
        ...(options.noReply ? { noReply: true as const } : {}),
        ...(options.attachments
          ? {
              attachments: [
                {
                  type: "image" as const,
                  id: "att-1",
                  name: "chart.png",
                  mimeType: "image/png",
                  sizeBytes: 128,
                },
              ],
            }
          : {}),
      }),
    );

  it("stays quiet for a blank quiet reply and narrates a reply marked noReply", () => {
    const state = createNarrationState(0);
    const wakeRun = RunId.make("run-wake");
    const userRun = RunId.make("run-user");
    const owedRun = RunId.make("run-owed");
    const failedSendRun = RunId.make("run-failed-send");
    const attachRun = RunId.make("run-attach");

    // A quiet wake, stored blank: the reply and the run's completion stay silent.
    assert.isNull(formatThreadEventForNarration(reply(1, wakeRun, ""), state));
    assert.isNull(formatThreadEventForNarration(makeRunCompletedEvent(2, wakeRun), state));

    assert.strictEqual(
      formatThreadEventForNarration(reply(3, userRun, "PR #1259 is ready."), state),
      "[Thread reply from Promachos agent] PR #1259 is ready.",
    );

    // Ingestion stores the quiet reply blank, then the run's end marks it `noReply` on the same
    // item; that second update narrates the note and the run's completion.
    const owedState = createNarrationState(0);
    const owedBlank = reply(1, owedRun, "");
    assert.isNull(formatThreadEventForNarration(owedBlank, owedState));
    assert.strictEqual(
      formatThreadEventForNarration(
        {
          ...owedBlank,
          sequence: 2,
          event: {
            ...owedBlank.event,
            payload: { ...owedBlank.event.payload, noReply: true } as OrchestrationV2TurnItem,
          },
        },
        owedState,
      ),
      "[Thread reply from Promachos agent] No reply.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(3, owedRun), owedState),
      "[Thread update] The agent run completed.",
    );

    // A failed send_to_user narrates the failure, the note, and the completion.
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          6,
          makeTurnItem({
            id: TurnItemId.make("item-failed-send"),
            runId: failedSendRun,
            ordinal: 6,
            type: "dynamic_tool",
            toolName: "mcp__t3-code__send_to_user",
            status: "failed",
          }),
        ),
        state,
      ),
      "[Thread error] Failed to send message to user.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(reply(7, failedSendRun, "", { noReply: true }), state),
      "[Thread reply from Promachos agent] No reply.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(8, failedSendRun), state),
      "[Thread update] The agent run completed.",
    );

    assert.strictEqual(
      formatThreadEventForNarration(
        reply(9, attachRun, "", { noReply: true, attachments: true }),
        state,
      ),
      "[Thread reply from Promachos agent] No reply (sent attachments).",
    );

    // An EMPTY_RESPONSE error item and failed run still narrate.
    const emptyErrRun = RunId.make("run-empty-err");
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          10,
          makeTurnItem({
            id: TurnItemId.make("item-empty-err"),
            runId: emptyErrRun,
            ordinal: 10,
            type: "error",
            status: "completed",
            failure: {
              class: "provider_error",
              code: "EMPTY_RESPONSE",
              message: "The provider completed the turn without a response.",
              retryable: true,
            },
          }),
        ),
        state,
      ),
      "[Thread error] The provider completed the turn without a response.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunStatusEvent(11, emptyErrRun, "failed"), state),
      "[Thread update] The agent run failed.",
    );
  });

  it.effect(
    "omits quiet replies from reconnect history and get_status while keeping a noReply reply's note",
    () =>
      Effect.gen(function* () {
        const makeTestLayer = (turnItems: ReadonlyArray<OrchestrationV2TurnItem>) => {
          const records = {
            thread: {
              id: threadId,
              projectId: ProjectId.make("proj-1"),
              title: "Staging rollout",
              providerInstanceId: ProviderInstanceId.make("codex"),
              modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
            },
            runs: [],
            turnItems,
            runtimeRequests: [],
          };
          return Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: Effect.succeed({ promachosHome: null } as never),
            }),
            Layer.mock(ProjectStore.ProjectStoreV2)({
              get: () => Effect.succeedNone,
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getThreadRecords: () => Effect.succeed(records as never),
            }),
            Layer.mock(Orchestrator.OrchestratorV2)({}),
          );
        };
        const run1 = RunId.make("run-1");
        const userAsk = makeTurnItem({
          id: TurnItemId.make("u1"),
          runId: run1,
          ordinal: 1,
          type: "user_message",
          createdBy: "user",
          text: "Deploy staging",
        });
        const earlier = makeTurnItem({
          id: TurnItemId.make("a1"),
          runId: run1,
          ordinal: 2,
          type: "assistant_message",
          text: "Staging deploy is live.",
          streaming: false,
        });

        // A quiet wake stored blank, then a streaming marker prefix, are both skipped.
        const wakeLayer = makeTestLayer([
          userAsk,
          earlier,
          makeTurnItem({
            id: TurnItemId.make("a2"),
            runId: RunId.make("run-2-wake"),
            ordinal: 3,
            type: "assistant_message",
            text: "",
            streaming: false,
          }),
          makeTurnItem({
            id: TurnItemId.make("a3"),
            runId: RunId.make("run-3-streaming"),
            ordinal: 4,
            type: "assistant_message",
            text: "[[no-",
            streaming: true,
            status: "running",
          }),
        ]);
        const wakeInstruction = yield* buildPromachosVoiceSystemInstruction({
          threadId,
          language: "en",
        }).pipe(Effect.provide(wakeLayer));
        assert.include(wakeInstruction, "User: Deploy staging");
        assert.include(wakeInstruction, "Promachos: Staging deploy is live.");
        assert.notInclude(wakeInstruction, NO_REPLY_MARKER);
        assert.notInclude(wakeInstruction, "Promachos: No reply");
        const wakeStatus = yield* executePromachosVoiceToolCall({
          threadId,
          sessionScopes: [AuthOrchestrationReadScope],
          call: { id: "tc-status-wake", name: "get_status", args: {} },
        }).pipe(Effect.provide(wakeLayer));
        assert.strictEqual(wakeStatus.status, "completed");
        assert.strictEqual(wakeStatus.response.latestAssistantMessage, "Staging deploy is live.");

        // A quiet reply marked noReply reads as the note, not the stale earlier answer.
        const owedLayer = makeTestLayer([
          userAsk,
          earlier,
          makeTurnItem({
            id: TurnItemId.make("a4"),
            runId: RunId.make("run-4-owed"),
            ordinal: 3,
            type: "assistant_message",
            text: "",
            noReply: true,
            streaming: false,
          }),
        ]);
        const owedInstruction = yield* buildPromachosVoiceSystemInstruction({
          threadId,
          language: "en",
        }).pipe(Effect.provide(owedLayer));
        assert.include(owedInstruction, "Promachos: No reply");
        const owedStatus = yield* executePromachosVoiceToolCall({
          threadId,
          sessionScopes: [AuthOrchestrationReadScope],
          call: { id: "tc-status-owed", name: "get_status", args: {} },
        }).pipe(Effect.provide(owedLayer));
        assert.strictEqual(owedStatus.response.latestAssistantMessage, "No reply");
      }),
  );
});
