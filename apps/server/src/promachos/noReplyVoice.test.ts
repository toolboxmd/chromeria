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

describe("Promachos voice no-reply marker readers", () => {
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

  it("hides silent wake markers and completion while narrating protected markers, failed send_to_user, and attachments", () => {
    const state = createNarrationState(0);
    const wakeRun = RunId.make("run-wake");
    const userRun = RunId.make("run-user");
    const failedSendRun = RunId.make("run-failed-send");
    const attachRun = RunId.make("run-attach");

    // 1. Silent wake: marker and run completion stay silent.
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          1,
          makeTurnItem({
            id: TurnItemId.make("item-wake-marker"),
            runId: wakeRun,
            ordinal: 1,
            type: "assistant_message",
            text: `  ${NO_REPLY_MARKER}\n`,
            streaming: false,
          }),
        ),
        state,
      ),
    );
    assert.isNull(formatThreadEventForNarration(makeRunCompletedEvent(2, wakeRun), state));

    // 2. Boundary marker is stripped on real text.
    const stripped = formatThreadEventForNarration(
      makeTurnItemEvent(
        3,
        makeTurnItem({
          id: TurnItemId.make("item-stripped"),
          runId: userRun,
          ordinal: 2,
          type: "assistant_message",
          text: `${NO_REPLY_MARKER}\nPR #1259 is ready.\n${NO_REPLY_MARKER}`,
          streaming: false,
        }),
      ),
      state,
    );
    assert.strictEqual(stripped, "[Thread reply from Promachos agent] PR #1259 is ready.");

    // 3. User-created run with exact marker narrates the note and run completion.
    const userMarkerRun = RunId.make("run-user-marker");
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          4,
          makeTurnItem({
            id: TurnItemId.make("item-user-q"),
            runId: userMarkerRun,
            ordinal: 3,
            type: "user_message",
            createdBy: "user",
            text: "Any updates?",
          }),
        ),
        state,
      ),
    );
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          5,
          makeTurnItem({
            id: TurnItemId.make("item-user-marker"),
            runId: userMarkerRun,
            ordinal: 4,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ),
        state,
      ),
      "[Thread reply from Promachos agent] No reply.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(6, userMarkerRun), state),
      "[Thread update] The agent run completed.",
    );

    // 4. Failed send_to_user narrates the failure, keeps the marker note, and narrates completion.
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          7,
          makeTurnItem({
            id: TurnItemId.make("item-failed-send"),
            runId: failedSendRun,
            ordinal: 5,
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
      formatThreadEventForNarration(
        makeTurnItemEvent(
          8,
          makeTurnItem({
            id: TurnItemId.make("item-failed-send-marker"),
            runId: failedSendRun,
            ordinal: 6,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ),
        state,
      ),
      "[Thread reply from Promachos agent] No reply.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(9, failedSendRun), state),
      "[Thread update] The agent run completed.",
    );

    // 5. Attachment-bearing marker narrates the attachment note and completion.
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          10,
          makeTurnItem({
            id: TurnItemId.make("item-attach-marker"),
            runId: attachRun,
            ordinal: 7,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
            attachments: [
              {
                type: "image",
                id: "att-1",
                name: "chart.png",
                mimeType: "image/png",
                sizeBytes: 128,
              },
            ],
          }),
        ),
        state,
      ),
      "[Thread reply from Promachos agent] No reply (sent attachments).",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(11, attachRun), state),
      "[Thread update] The agent run completed.",
    );

    // 5b. User-started run that launches a background command and ends with "\n" or [[no-reply]] suppresses premature completion.
    const userSilentBgRun = RunId.make("run-user-silent-bg");
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          12,
          makeTurnItem({
            id: TurnItemId.make("item-user-bg"),
            runId: userSilentBgRun,
            ordinal: 8,
            type: "user_message",
            createdBy: "user",
            text: "ok mozesz git",
          }),
        ),
        state,
      ),
    );
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          13,
          makeTurnItem({
            id: TurnItemId.make("item-assistant-blank"),
            runId: userSilentBgRun,
            ordinal: 9,
            type: "assistant_message",
            text: "\n",
            streaming: false,
          }),
        ),
        state,
      ),
    );
    assert.isNull(formatThreadEventForNarration(makeRunCompletedEvent(14, userSilentBgRun), state));

    const delegatedState = createNarrationState(0);
    const userDelegatedNoReplyRun = RunId.make("run-user-delegated-no-reply");
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          1,
          makeTurnItem({
            id: TurnItemId.make("item-user-del"),
            runId: userDelegatedNoReplyRun,
            ordinal: 1,
            type: "user_message",
            createdBy: "user",
            text: "check that page",
          }),
        ),
        delegatedState,
      ),
    );
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          2,
          makeTurnItem({
            id: TurnItemId.make("item-user-del-tool"),
            runId: userDelegatedNoReplyRun,
            ordinal: 2,
            type: "dynamic_tool",
            toolName: "mcp__t3-code__delegate_task",
            status: "completed",
          }),
        ),
        delegatedState,
      ),
    );
    assert.isNull(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          3,
          makeTurnItem({
            id: TurnItemId.make("item-user-del-marker"),
            runId: userDelegatedNoReplyRun,
            ordinal: 3,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ),
        delegatedState,
      ),
    );
    assert.isNull(
      formatThreadEventForNarration(
        makeRunCompletedEvent(4, userDelegatedNoReplyRun),
        delegatedState,
      ),
    );

    // 5c. EMPTY_RESPONSE error item + failed run still narrates the error and run failure.
    const emptyErrRun = RunId.make("run-empty-err");
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          15,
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
      formatThreadEventForNarration(makeRunStatusEvent(16, emptyErrRun, "failed"), state),
      "[Thread update] The agent run failed.",
    );

    // 6. Mid-run call start without snapshot keeps unknown run unknown across waiting -> running updates.
    const unseededState = createNarrationState(10);
    const preCallRun = RunId.make("run-pre-call");
    assert.strictEqual(
      formatThreadEventForNarration(makeRunStatusEvent(11, preCallRun, "waiting"), unseededState),
      "[Thread update] The agent run is waiting for user input or approval.",
    );
    assert.isNull(
      formatThreadEventForNarration(makeRunStatusEvent(12, preCallRun, "running"), unseededState),
    );
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          13,
          makeTurnItem({
            id: TurnItemId.make("item-unknown-marker"),
            runId: preCallRun,
            ordinal: 8,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ),
        unseededState,
      ),
      "[Thread reply from Promachos agent] No reply.",
    );
    assert.strictEqual(
      formatThreadEventForNarration(makeRunCompletedEvent(14, preCallRun), unseededState),
      "[Thread update] The agent run completed.",
    );

    const seededState = createNarrationState(10, [
      makeTurnItem({
        id: TurnItemId.make("item-seed-user"),
        runId: preCallRun,
        ordinal: 1,
        type: "user_message",
        createdBy: "user",
        text: "Run check",
      }),
    ]);
    assert.strictEqual(
      formatThreadEventForNarration(
        makeTurnItemEvent(
          11,
          makeTurnItem({
            id: TurnItemId.make("item-seeded-user-marker"),
            runId: preCallRun,
            ordinal: 2,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ),
        seededState,
      ),
      "[Thread reply from Promachos agent] No reply.",
    );
  });

  it.effect(
    "omits silent wake markers in reconnect history and get_status while preserving protected markers as No reply",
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

        // Case A: silent wake marker after real reply is skipped in reconnect and get_status.
        const run1 = RunId.make("run-1");
        const run2 = RunId.make("run-2-wake");
        const run3 = RunId.make("run-3-streaming");
        const wakeLayer = makeTestLayer([
          makeTurnItem({
            id: TurnItemId.make("u1"),
            runId: run1,
            ordinal: 1,
            type: "user_message",
            createdBy: "user",
            text: "Deploy staging",
          }),
          makeTurnItem({
            id: TurnItemId.make("a1"),
            runId: run1,
            ordinal: 2,
            type: "assistant_message",
            text: `${NO_REPLY_MARKER}\nStaging deploy is live.`,
            streaming: false,
          }),
          makeTurnItem({
            id: TurnItemId.make("a2"),
            runId: run2,
            ordinal: 3,
            type: "assistant_message",
            text: `  ${NO_REPLY_MARKER}  `,
            streaming: false,
          }),
          makeTurnItem({
            id: TurnItemId.make("a3"),
            runId: run3,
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

        // Case B: protected user-run marker is preserved in reconnect and reported by get_status (not the stale earlier answer).
        const run4 = RunId.make("run-4-user-marker");
        const protectedLayer = makeTestLayer([
          makeTurnItem({
            id: TurnItemId.make("u1"),
            runId: run1,
            ordinal: 1,
            type: "user_message",
            createdBy: "user",
            text: "Deploy staging",
          }),
          makeTurnItem({
            id: TurnItemId.make("a1"),
            runId: run1,
            ordinal: 2,
            type: "assistant_message",
            text: "Staging deploy is live.",
            streaming: false,
          }),
          makeTurnItem({
            id: TurnItemId.make("u4"),
            runId: run4,
            ordinal: 3,
            type: "user_message",
            createdBy: "user",
            text: "Did prod finish?",
          }),
          makeTurnItem({
            id: TurnItemId.make("a4"),
            runId: run4,
            ordinal: 4,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ]);

        const protectedInstruction = yield* buildPromachosVoiceSystemInstruction({
          threadId,
          language: "en",
        }).pipe(Effect.provide(protectedLayer));
        assert.include(protectedInstruction, "User: Did prod finish?");
        assert.include(protectedInstruction, "Promachos: No reply");
        assert.notInclude(protectedInstruction, NO_REPLY_MARKER);

        const protectedStatus = yield* executePromachosVoiceToolCall({
          threadId,
          sessionScopes: [AuthOrchestrationReadScope],
          call: { id: "tc-status-protected", name: "get_status", args: {} },
        }).pipe(Effect.provide(protectedLayer));
        assert.strictEqual(protectedStatus.status, "completed");
        assert.strictEqual(protectedStatus.response.latestAssistantMessage, "No reply");

        // Case C: failed send_to_user run marker reports No reply in get_status instead of stale reply.
        const run5 = RunId.make("run-5-failed-send");
        const failedSendLayer = makeTestLayer([
          makeTurnItem({
            id: TurnItemId.make("a1"),
            runId: run1,
            ordinal: 1,
            type: "assistant_message",
            text: "Earlier reply.",
            streaming: false,
          }),
          makeTurnItem({
            id: TurnItemId.make("t5"),
            runId: run5,
            ordinal: 2,
            type: "dynamic_tool",
            toolName: "send_to_user",
            status: "failed",
          }),
          makeTurnItem({
            id: TurnItemId.make("a5"),
            runId: run5,
            ordinal: 3,
            type: "assistant_message",
            text: NO_REPLY_MARKER,
            streaming: false,
          }),
        ]);
        const failedSendStatus = yield* executePromachosVoiceToolCall({
          threadId,
          sessionScopes: [AuthOrchestrationReadScope],
          call: { id: "tc-status-failed-send", name: "get_status", args: {} },
        }).pipe(Effect.provide(failedSendLayer));
        assert.strictEqual(failedSendStatus.response.latestAssistantMessage, "No reply");

        // Case D: user run with streaming prefix ("[[no-re" or "[[no-reply]]\n") hides the raw prefix in get_status.
        const run6 = RunId.make("run-6-user-stream");
        for (const prefix of ["[[no-re", `${NO_REPLY_MARKER}\n`]) {
          const userStreamLayer = makeTestLayer([
            makeTurnItem({
              id: TurnItemId.make("a1"),
              runId: run1,
              ordinal: 1,
              type: "assistant_message",
              text: "Earlier reply.",
              streaming: false,
            }),
            makeTurnItem({
              id: TurnItemId.make("u6"),
              runId: run6,
              ordinal: 2,
              type: "user_message",
              createdBy: "user",
              text: "Any news?",
            }),
            makeTurnItem({
              id: TurnItemId.make("a6"),
              runId: run6,
              ordinal: 3,
              type: "assistant_message",
              text: prefix,
              streaming: true,
              status: "running",
            }),
          ]);
          const streamStatus = yield* executePromachosVoiceToolCall({
            threadId,
            sessionScopes: [AuthOrchestrationReadScope],
            call: { id: "tc-status-user-stream", name: "get_status", args: {} },
          }).pipe(Effect.provide(userStreamLayer));
          assert.strictEqual(streamStatus.response.latestAssistantMessage, "Earlier reply.");
        }
      }),
  );
});
