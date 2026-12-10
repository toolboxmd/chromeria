import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { NO_REPLY_MARKER } from "@t3tools/shared/noReply";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { createNarrationState, formatThreadEventForNarration } from "./PromachosVoiceNarration.ts";
import { buildPromachosVoiceSystemInstruction } from "./PromachosVoicePrompt.ts";
import { executePromachosVoiceToolCall } from "./PromachosVoiceTools.ts";

describe("Promachos voice no-reply marker readers", () => {
  const threadId = ThreadId.make("thread-voice-no-reply");
  const now = DateTime.makeUnsafe("2026-12-10T12:00:00.000Z");

  const makeTurnItem = (
    overrides: Partial<OrchestrationV2TurnItem> & {
      readonly id: TurnItemId;
      readonly runId: RunId;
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
    return {
      ...base,
      id: overrides.id,
      status: overrides.status ?? "completed",
      type: "assistant_message",
      messageId: MessageId.make(`msg-${overrides.id}`),
      text: overrides.text,
      streaming: overrides.streaming,
    };
  };

  it("skips exact markers and silent wake completion in live voice narration while stripping first/last lines", () => {
    const state = createNarrationState(0);
    const wakeRun = RunId.make("run-wake");
    const userRun = RunId.make("run-user");

    assert.isNull(
      formatThreadEventForNarration(
        {
          sequence: 1,
          commandId: null,
          event: {
            id: "ev-1" as never,
            type: "turn-item.updated",
            threadId,
            occurredAt: now,
            payload: makeTurnItem({
              id: TurnItemId.make("item-wake-marker"),
              runId: wakeRun,
              ordinal: 1,
              type: "assistant_message",
              text: `  ${NO_REPLY_MARKER}\n`,
              streaming: false,
            }),
          },
        },
        state,
      ),
    );

    assert.isNull(
      formatThreadEventForNarration(
        {
          sequence: 2,
          commandId: null,
          event: {
            id: "ev-2" as never,
            type: "run.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: wakeRun,
              threadId,
              ordinal: 1,
              provider: "codex",
              status: "completed",
              requestedAt: now,
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              userMessageId: null,
              failure: null,
            } as never,
          },
        },
        state,
      ),
    );

    const stripped = formatThreadEventForNarration(
      {
        sequence: 3,
        commandId: null,
        event: {
          id: "ev-3" as never,
          type: "turn-item.updated",
          threadId,
          occurredAt: now,
          payload: makeTurnItem({
            id: TurnItemId.make("item-stripped"),
            runId: userRun,
            ordinal: 2,
            type: "assistant_message",
            text: `${NO_REPLY_MARKER}\nPR #1259 is ready.\n${NO_REPLY_MARKER}`,
            streaming: false,
          }),
        },
      },
      state,
    );
    assert.strictEqual(stripped, "[Thread reply from Promachos agent] PR #1259 is ready.");
  });

  it.effect(
    "filters marker messages from reconnect history and get_status while falling back to the prior real reply",
    () =>
      Effect.gen(function* () {
        const run1 = RunId.make("run-1");
        const run2 = RunId.make("run-2");
        const run3 = RunId.make("run-3");
        const turnItems: ReadonlyArray<OrchestrationV2TurnItem> = [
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
        ];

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

        const testLayer = Layer.mergeAll(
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

        const instruction = yield* buildPromachosVoiceSystemInstruction({
          threadId,
          language: "en",
        }).pipe(Effect.provide(testLayer));

        assert.include(instruction, "User: Deploy staging");
        assert.include(instruction, "Promachos: Staging deploy is live.");
        assert.notInclude(instruction, NO_REPLY_MARKER);

        const status = yield* executePromachosVoiceToolCall({
          threadId,
          sessionScopes: [AuthOrchestrationReadScope],
          call: { id: "tc-status", name: "get_status", args: {} },
        }).pipe(Effect.provide(testLayer));

        assert.strictEqual(status.status, "completed");
        assert.strictEqual(status.response.latestAssistantMessage, "Staging deploy is live.");
      }),
  );
});
