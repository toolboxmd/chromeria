// oxlint-disable effecttsgo/node-builtin-import -- workflow fixtures use files and the fake Claude CLI uses Node streams

import * as NodePath from "node:path";

import * as ClaudeSdk from "@anthropic-ai/claude-agent-sdk";

import type { SDKMessage, SDKResultMessage, SDKUserMessage } from "@anthropic-ai/claude-agent-sdk";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";

import * as NodeServices from "@effect/platform-node/NodeServices";

import {
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ClaudeSettings } from "@t3tools/contracts/settings";

import { assert, describe, it } from "@effect/vitest";

import * as DateTime from "effect/DateTime";

import * as Deferred from "effect/Deferred";

import * as SecureRandom from "effect/crypto/SecureRandom";

import * as Effect from "effect/Effect";

import * as Exit from "effect/Exit";

import * as FileSystem from "effect/FileSystem";

import * as Fiber from "effect/Fiber";

import * as Layer from "effect/Layer";

import * as Path from "effect/Path";

import * as PubSub from "effect/PubSub";

import * as Queue from "effect/Queue";

import * as Schema from "effect/Schema";

import * as Scope from "effect/Scope";

import * as Stream from "effect/Stream";

import * as TestClock from "effect/testing/TestClock";

import { expect } from "vite-plus/test";

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";

import { type ClaudeModelCatalog } from "../../provider/ClaudeModelCatalog.ts";

import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";

import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

import * as ClaudeAdapter from "./ClaudeAdapter.ts";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";

import * as ProviderInstallationGate from "../../provider/ProviderInstallationGate.ts";

const NOOP_RESOLVE_SETTINGS: typeof ClaudeSdk.resolveSettings = async () => ({
  effective: {},
  provenance: {},
  sources: [],
});

const layerAdapterTest = Layer.mergeAll(IdAllocator.layer, McpProviderSessions.layer).pipe(
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});

const CLAUDE_TEST_MODEL_SELECTION = {
  instanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
  model: "claude-sonnet-4-6",
  options: [{ id: "effort", value: "ultrathink" }],
} satisfies ModelSelection;

const CLAUDE_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});

function makeClaudeTestAppThread(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly title?: string;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make(`project-${input.threadId}`),
    title: input.title ?? "Claude attachment test",
    providerInstanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: input.providerThread.id,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: input.threadId,
    },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

function makeClaudeTestTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
  readonly attachments: ProviderAdapter.ProviderAdapterTurnInput["message"]["attachments"];
  readonly providerTurnOrdinal?: number;
  readonly nativeThreadHasTurns?: boolean;
  readonly title?: string;
  readonly messageCreatedBy?: ProviderAdapter.ProviderAdapterTurnInput["message"]["createdBy"];
  readonly messageCreationSource?: ProviderAdapter.ProviderAdapterTurnInput["message"]["creationSource"];
  readonly modelSelection?: ModelSelection;
  readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
}): ProviderAdapter.ProviderAdapterTurnInput {
  return {
    appThread: makeClaudeTestAppThread(input),
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: input.providerTurnOrdinal ?? 1,
    ...(input.nativeThreadHasTurns === undefined
      ? {}
      : { nativeThreadHasTurns: input.nativeThreadHasTurns }),
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: input.messageCreatedBy ?? "user",
      creationSource: input.messageCreationSource ?? "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: input.attachments,
    },
    modelSelection: input.modelSelection ?? CLAUDE_TEST_MODEL_SELECTION,
    runtimePolicy: input.runtimePolicy ?? CLAUDE_TEST_RUNTIME_POLICY,
  };
}

describe("ClaudeAdapter provider installation gate", () => {
  const testEnding = it.effect.each(["expiry", "retirement"] as const);

  testEnding("bounds Claude query admission on %s", (ending) =>
    Effect.scoped(
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const gate = yield* ProviderInstallationGate.ProviderInstallationGate.pipe(
          Effect.provide(ProviderInstallationGate.layer),
        );
        const retired = yield* Deferred.make<void>();
        const waiting = yield* Deferred.make<void>();
        const log: Array<string> = [];
        const instanceId = ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID;
        const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
          resolveSettings: NOOP_RESOLVE_SETTINGS,
          instanceId,
          settings: DEFAULT_CLAUDE_SETTINGS,
          environment: {},
          attachmentsDir: yield* fileSystem.makeTempDirectoryScoped({
            prefix: "t3-claude-gate-",
          }),
          fileSystem,
          path: yield* Path.Path,
          random: yield* SecureRandom.SecureRandom,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          installationGate: ProviderInstallationGate.ProviderInstallationGate.of({
            execute: (id, effect, wait, retiredSignal, retryOpen, session) =>
              gate.execute(
                id,
                Effect.sync(() => log.push(`enter ${id}`)).pipe(
                  Effect.andThen(effect),
                  Effect.ensuring(Effect.sync(() => log.push("exit"))),
                ),
                wait &&
                  ((permit) =>
                    Deferred.succeed(waiting, undefined).pipe(Effect.andThen(wait(permit)))),
                retiredSignal,
                retryOpen,
                session,
              ),
            update: () => Effect.die("unused"),
            setInstallationResolver: () => Effect.void,
          }),
          queryRunner: {
            allocateSessionId: Effect.succeed("native-thread-claude-gate"),
            open: (input) =>
              Effect.gen(function* () {
                log.push("open query");
                if (input.onStartupPhase !== undefined) yield* input.onStartupPhase("mcp");
                return {
                  messages: Stream.never,
                  offer: () => Effect.void,
                  setModel: () => Effect.void,
                  applyFlagSettings: () => Effect.void,
                  setPermissionMode: () => Effect.void,
                  renameSession: () => Effect.void,
                  hasListeningServer: Effect.succeed(false),
                  backgroundTasks: () => Effect.succeed(false),
                  mcpServerStatus: Effect.succeed([]),
                  readMcpResource: () => Effect.die("unexpected MCP resource read"),
                  callMcpTool: () => Effect.die("unexpected MCP tool call"),
                  mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                  mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                  reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                  listPermissionRules: Effect.die("unexpected permission rules read"),
                  stopTask: () => Effect.void,
                  interrupt: Effect.void,
                  close: Effect.void,
                } satisfies ClaudeAdapter.ClaudeAgentSdkQuerySession;
              }),
            forkSession: () => Effect.die("unused"),
            subagentLaunchToolUseId: () => Effect.succeed(null),
            subagentModel: () => Effect.succeed(null),
            assertComplete: Effect.void,
          },
        });
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-gate-cwd-" }),
        });
        const threadId = ThreadId.make("thread-claude-gate");
        const runtime = yield* adapter.openSession({
          retired: Deferred.await(retired),
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-claude-gate"),
          modelSelection: CLAUDE_TEST_MODEL_SELECTION,
          runtimePolicy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection: CLAUDE_TEST_MODEL_SELECTION,
          runtimePolicy,
        });
        assert.deepStrictEqual(log, []);
        // No CLI runs until a turn launches one, and turn start publishes this record.
        assert.equal(runtime.providerSession.startupPhase, "launch");

        const start = runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId,
            providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-gate"),
            text: "Hello",
            attachments: [],
            runtimePolicy,
          }),
        );

        const release = yield* Deferred.make<void>();
        const updating = yield* gate
          .update([instanceId], Deferred.await(release))
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const blocked = yield* start.pipe(Effect.exit, Effect.forkScoped);
        yield* Deferred.await(waiting);
        if (ending === "retirement") yield* Deferred.succeed(retired, undefined);
        yield* TestClock.adjust("45 seconds");
        const exit = yield* Fiber.join(blocked);
        assert.isTrue(Exit.isFailure(exit));
        if (Exit.isFailure(exit))
          assert.include(
            makeProviderFailure({ cause: exit.cause }).message,
            ending === "retirement" ? "retired" : "Waiting for provider update",
          );
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(updating);
        assert.deepStrictEqual(log, []);
        if (ending === "retirement") {
          const stale = yield* Effect.exit(start);
          assert.isTrue(Exit.isFailure(stale));
          assert.deepStrictEqual(log, []);
          return;
        }
        yield* start;

        assert.deepStrictEqual(log, [`enter ${instanceId}`, "open query", "exit"]);
        // Once the open's own step ends, the CLI is still launching when the turn runs.
        const startup = yield* runtime.events.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider_session.updated" || event.type === "provider_turn.updated",
          ),
          Stream.take(4),
          Stream.runCollect,
        );
        assert.deepStrictEqual(
          Array.from(startup, (event) =>
            event.type === "provider_session.updated"
              ? (event.providerSession.startupPhase ?? null)
              : event.type === "provider_turn.updated"
                ? event.providerTurn.status
                : null,
          ),
          ["launch", "mcp", "launch", "running"],
        );
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );
});
describe("ClaudeAdapter native fork", () => {
  it.effect.each([false, true])(
    "forks at the source assistant cursor and resumes the forked session (legacy: %s)",
    (legacy) =>
      Effect.scoped(
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
            prefix: "t3-claude-v2-fork-attachments-",
          });
          const openedQueries: Array<ClaudeAdapter.ClaudeAgentSdkQueryOpenInput> = [];
          const forkCalls: Array<ClaudeAdapter.ClaudeAgentSdkSessionForkInput> = [];
          const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
            resolveSettings: NOOP_RESOLVE_SETTINGS,
            instanceId: ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID,
            settings: DEFAULT_CLAUDE_SETTINGS,
            environment: { CLAUDE_CONFIG_DIR: "/custom/claude-home" },
            attachmentsDir,
            fileSystem,
            path: yield* Path.Path,
            random: yield* SecureRandom.SecureRandom,
            idAllocator,
            queryRunner: {
              allocateSessionId: Effect.succeed("source-native-session"),
              open: (input) =>
                Effect.sync(() => {
                  openedQueries.push(input);
                  return {
                    messages: Stream.never,
                    offer: () => Effect.void,
                    setModel: () => Effect.void,
                    applyFlagSettings: () => Effect.void,
                    setPermissionMode: () => Effect.void,
                    renameSession: () => Effect.void,
                    hasListeningServer: Effect.succeed(false),
                    backgroundTasks: () => Effect.succeed(false),
                    mcpServerStatus: Effect.succeed([]),
                    readMcpResource: () => Effect.die("unexpected MCP resource read"),
                    callMcpTool: () => Effect.die("unexpected MCP tool call"),
                    mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                    mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                    reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                    listPermissionRules: Effect.die("unexpected permission rules read"),
                    stopTask: () => Effect.void,
                    interrupt: Effect.void,
                    close: Effect.void,
                  };
                }),
              forkSession: (input) =>
                Effect.sync(() => {
                  forkCalls.push(input);
                  return { sessionId: "forked-native-session" };
                }),
              subagentLaunchToolUseId: () => Effect.succeed(null),
              subagentModel: () => Effect.succeed(null),
              assertComplete: Effect.void,
            },
          });
          const providerSessionId = ProviderSessionId.make("provider-session-claude-fork");
          const sourceThreadId = ThreadId.make("thread-claude-fork-source");
          const targetThreadId = ThreadId.make("thread-claude-fork-target");
          const runtime = yield* adapter.openSession({
            threadId: sourceThreadId,
            providerSessionId,
            modelSelection: {
              instanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
              model: "claude-sonnet-4-6",
            },
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: "/workspace",
            }),
          });
          const sourceProviderThread = yield* runtime.ensureThread({
            threadId: sourceThreadId,
            modelSelection: {
              instanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
              model: "claude-sonnet-4-6",
            },
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: "/workspace",
            }),
          });
          const now = yield* DateTime.now;
          const providerTurnId = ProviderTurnId.make("provider-turn-claude-source");
          const forkedProviderThread = yield* runtime.forkThread({
            sourceProviderThread,
            sourceProviderTurns: [
              {
                id: providerTurnId,
                providerThreadId: sourceProviderThread.id,
                nodeId: NodeId.make("node-claude-source"),
                runAttemptId: RunAttemptId.make("run-attempt-claude-source"),
                nativeTurnRef: {
                  driver: ClaudeAdapter.CLAUDE_PROVIDER,
                  nativeId: legacy ? "assistant-message-cursor" : "native-user-uuid",
                  strength: "weak",
                },
                ...(legacy
                  ? {}
                  : {
                      nativeConversationHeadRef: {
                        driver: ClaudeAdapter.CLAUDE_PROVIDER,
                        nativeId: "assistant-message-cursor",
                        strength: "weak" as const,
                      },
                    }),
                ordinal: 1,
                status: "completed",
                startedAt: now,
                completedAt: now,
              },
            ],
            providerTurnId,
            targetThreadId,
          });

          assert.deepEqual(forkCalls, [
            {
              sessionId: "source-native-session",
              options: {
                upToMessageId: "assistant-message-cursor",
              },
              environment: { CLAUDE_CONFIG_DIR: "/custom/claude-home" },
              threadId: targetThreadId,
              providerSessionId,
            },
          ]);
          assert.equal(forkedProviderThread.nativeThreadRef?.nativeId, "forked-native-session");
          assert.equal(forkedProviderThread.forkedFrom?.providerThreadId, sourceProviderThread.id);
          assert.equal(forkedProviderThread.forkedFrom?.providerTurnId, providerTurnId);

          yield* runtime.startTurn({
            appThread: {
              createdBy: "user",
              creationSource: "web",
              id: targetThreadId,
              projectId: ProjectId.make("project-claude-fork-target"),
              title: "Claude fork target",
              providerInstanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
              modelSelection: {
                instanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
                model: "claude-sonnet-4-6",
              },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: forkedProviderThread.id,
              lineage: {
                parentThreadId: sourceThreadId,
                relationshipToParent: "fork",
                rootThreadId: sourceThreadId,
              },
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
            threadId: targetThreadId,
            runId: RunId.make("run-claude-fork-target"),
            runOrdinal: 1,
            providerTurnOrdinal: 1,
            attemptId: RunAttemptId.make("run-attempt-claude-fork-target"),
            rootNodeId: NodeId.make("node-claude-fork-target-root"),
            providerThread: forkedProviderThread,
            message: {
              createdBy: "user",
              creationSource: "web",
              messageId: MessageId.make("message-claude-fork-target"),
              text: "Respond with fork ok",
              attachments: [],
            },
            modelSelection: {
              instanceId: ProviderInstanceId.make(ClaudeAdapter.CLAUDE_PROVIDER),
              model: "claude-sonnet-4-6",
            },
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: "/workspace",
            }),
          });

          assert.equal(openedQueries[0]?.options.resume, "forked-native-session");
          assert.equal(openedQueries[0]?.options.sessionId, undefined);
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );
});
const encodeJsonString = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

describe("ClaudeAdapter background wake turns", () => {
  const WAKE_NATIVE_SESSION = "native-thread-claude-wake";

  const WAKE_TASK_ID = "bdqirlcyw";

  const WAKE_TOOL_USE_ID = "toolu_01Rs6JNNf5SqHRxpq5DeJHrW";

  const WAKE_TASK_DESCRIPTION = "Background sleep test";

  const WAKE_SUMMARY = 'Background command "Background sleep test" completed (exit code 0)';

  const WAKE_ASSISTANT_TEXT = "WAKE_DONE";

  const WAKE_RESULT_TEXT = "WAKE_DONE";

  function claudeSdkFrame(frame: unknown): SDKMessage {
    if (
      typeof frame !== "object" ||
      frame === null ||
      typeof Reflect.get(frame, "type") !== "string"
    ) {
      throw new Error("Frame is not a Claude Agent SDK message.");
    }
    return frame as SDKMessage;
  }

  const wakePurpose = {
    version: 1,
    scope: {
      type: "single",
      reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 11 },
    },
    provenance: { type: "declared" },
  } as const;

  const wakeToolCall = claudeSdkFrame({
    type: "assistant",
    message: {
      model: "claude-sonnet-4-6",
      id: "msg_wake_tool_call",
      type: "message",
      role: "assistant",
      content: [
        { type: "tool_use", id: WAKE_TOOL_USE_ID, name: "Bash", input: { command: "sleep 8" } },
      ],
    },
    parent_tool_use_id: null,
    uuid: "00000000-0000-4000-8000-000000002620",
    session_id: WAKE_NATIVE_SESSION,
  });

  const wakeTaskStarted = claudeSdkFrame({
    type: "system",
    subtype: "task_started",
    task_id: WAKE_TASK_ID,
    tool_use_id: WAKE_TOOL_USE_ID,
    description: WAKE_TASK_DESCRIPTION,
    is_backgrounded: true,
    task_type: "local_bash",
    uuid: "00000000-0000-4000-8000-000000000101",
    session_id: WAKE_NATIVE_SESSION,
  });

  const makeAssistantTextFrame = (input: {
    readonly uuid: string;
    readonly text: string;
    readonly model?: string;
  }) =>
    claudeSdkFrame({
      type: "assistant",
      message: {
        model: input.model ?? "claude-sonnet-4-6",
        id: `msg_${input.uuid}`,
        type: "message",
        role: "assistant",
        content: [{ type: "text", text: input.text }],
        stop_reason: null,
        stop_sequence: null,
        usage: {
          input_tokens: 1,
          output_tokens: 1,
          cache_creation_input_tokens: 0,
          cache_read_input_tokens: 0,
        },
      },
      parent_tool_use_id: null,
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  const makeAssistantErrorFrame = (input: {
    readonly uuid: string;
    readonly error:
      | "authentication_failed"
      | "invalid_request"
      | "rate_limit"
      | "server_error"
      | undefined;
    readonly text?: string;
    readonly parentToolUseId?: string | null;
    readonly apiErrorParams?: unknown;
  }) =>
    claudeSdkFrame({
      type: "assistant",
      message: {
        model: "claude-sonnet-4-6",
        id: `msg_${input.uuid}`,
        type: "message",
        role: "assistant",
        content: [{ type: "text", text: input.text ?? "Claude could not complete this request." }],
        stop_reason: null,
        stop_sequence: null,
        usage: {
          input_tokens: 1,
          output_tokens: 1,
          cache_creation_input_tokens: 0,
          cache_read_input_tokens: 0,
        },
      },
      parent_tool_use_id: input.parentToolUseId ?? null,
      ...(input.error === undefined ? {} : { error: input.error }),
      ...(input.apiErrorParams === undefined ? {} : { api_error_params: input.apiErrorParams }),
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  const makeResultFrame = (input: {
    readonly uuid: string;
    readonly result: string;
    readonly numTurns?: number;
    readonly origin?: { readonly kind: "task-notification" };
    readonly subtype?: string;
    readonly isError?: boolean;
    readonly errors?: ReadonlyArray<string>;
    readonly apiErrorStatus?: number;
    // null omits the field, as the CLI does on a zero-turn result.
    readonly terminalReason?: SDKResultMessage["terminal_reason"] | null;
    readonly usage?: {
      readonly input_tokens: number;
      readonly output_tokens: number;
      readonly cache_creation_input_tokens: number;
      readonly cache_read_input_tokens: number;
    };
    readonly modelUsage?: SDKResultMessage["modelUsage"];
  }) =>
    claudeSdkFrame({
      type: "result",
      subtype: input.subtype ?? "success",
      duration_ms: 10,
      duration_api_ms: 10,
      is_error: input.isError ?? false,
      num_turns: input.numTurns ?? 1,
      result: input.result,
      stop_reason: "end_turn",
      total_cost_usd: 0,
      usage: input.usage ?? {
        input_tokens: 1,
        output_tokens: 1,
        cache_creation_input_tokens: 0,
        cache_read_input_tokens: 0,
      },
      modelUsage: input.modelUsage ?? {},
      permission_denials: [],
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
      ...(input.origin === undefined ? {} : { origin: input.origin }),
      ...(input.errors === undefined ? {} : { errors: input.errors }),
      ...(input.apiErrorStatus === undefined ? {} : { api_error_status: input.apiErrorStatus }),
      ...(input.terminalReason === null
        ? {}
        : { terminal_reason: input.terminalReason ?? "completed" }),
    });

  const turnOneResult = makeResultFrame({
    uuid: "00000000-0000-4000-8000-000000000102",
    result: "Kicked off the build in the background.",
  });

  const wakeNotification = claudeSdkFrame({
    type: "system",
    subtype: "task_notification",
    task_id: WAKE_TASK_ID,
    tool_use_id: WAKE_TOOL_USE_ID,
    status: "completed",
    output_file: `/tmp/claude-replay/tasks/${WAKE_TASK_ID}.output`,
    summary: WAKE_SUMMARY,
    uuid: "00000000-0000-4000-8000-000000000103",
    session_id: WAKE_NATIVE_SESSION,
  });

  const wakeAssistant = makeAssistantTextFrame({
    uuid: "00000000-0000-4000-8000-000000000107",
    text: WAKE_ASSISTANT_TEXT,
  });

  const wakeTurnInit = claudeSdkFrame({
    type: "system",
    subtype: "init",
    uuid: "00000000-0000-4000-8000-000000000110",
    session_id: WAKE_NATIVE_SESSION,
  });

  const wakeResult = makeResultFrame({
    uuid: "00000000-0000-4000-8000-000000000104",
    result: WAKE_RESULT_TEXT,
    origin: { kind: "task-notification" },
  });

  // Harnesses notify after every recorded event, continuation, or prompt, so a
  // wait re-checks exactly when the state it reads changes. Subscribing before
  // the first check means a change that lands in between is not lost.
  const makeChangeSignal = Effect.gen(function* () {
    const changes = yield* PubSub.unbounded<void>();
    const until = (predicate: () => boolean): Effect.Effect<void> =>
      Effect.scoped(
        Effect.gen(function* () {
          const subscription = yield* PubSub.subscribe(changes);
          while (!predicate()) yield* PubSub.take(subscription);
        }),
      );
    return { notify: PubSub.publish(changes, undefined), until };
  });

  const makeWakeHarnessWithOptions = (options?: {
    readonly close?: (
      sdkMessages: Queue.Queue<SDKMessage>,
    ) => Effect.Effect<void, ClaudeAdapter.ClaudeAgentSdkQueryRunnerError>;
    readonly interrupt?: Effect.Effect<void, ClaudeAdapter.ClaudeAgentSdkQueryRunnerError>;
    readonly setPermissionMode?: ClaudeAdapter.ClaudeAgentSdkQuerySession["setPermissionMode"];
    readonly setModel?: (
      model: string,
      offerAndWait: (message: SDKMessage) => Effect.Effect<void>,
    ) => Effect.Effect<void>;
    readonly renameSession?: ClaudeAdapter.ClaudeAgentSdkQuerySession["renameSession"];
    readonly applyFlagSettings?: ClaudeAdapter.ClaudeAgentSdkQuerySession["applyFlagSettings"];
    readonly stopTask?: (
      taskId: string,
    ) => Effect.Effect<void, ClaudeAdapter.ClaudeAgentSdkQueryRunnerError>;
    readonly backgroundTasks?: (
      toolUseId: string,
    ) => Effect.Effect<boolean, ClaudeAdapter.ClaudeAgentSdkQueryRunnerError>;
    readonly mcp?: Pick<
      ClaudeAdapter.ClaudeAgentSdkQuerySession,
      "mcpServerStatus" | "readMcpResource" | "callMcpTool"
    > &
      Partial<Pick<ClaudeAdapter.ClaudeAgentSdkQuerySession, "listPermissionRules">>;
    readonly environment?: NodeJS.ProcessEnv;
    readonly onSessionInit?: (cwd: string) => Effect.Effect<void>;
    readonly subagentLaunchToolUseId?: string;
    readonly subagentModel?: string;
    readonly nativeSessionId?: string;
    readonly settings?: ClaudeSettings;
    readonly modelCatalog?: Effect.Effect<ClaudeModelCatalog>;
    readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
    // A CLI process opened after the first streams from its own queue, so the
    // first one can exit (Queue.shutdown) and a later turn can start another.
    readonly freshQueueOnReopen?: boolean;
    readonly forkSession?: ClaudeAdapter.ClaudeAgentSdkQueryRunnerShape["forkSession"];
    readonly allocateSessionId?: Effect.Effect<string>;
    readonly offer?: (message: SDKUserMessage) => Effect.Effect<void>;
    readonly promptSuggestions?: boolean;
    readonly routeModelCatalog?: ClaudeAdapter.ClaudeAdapterOptions["routeModelCatalog"];
  }) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const attachmentsDir = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-claude-v2-wake-",
      });
      const sdkMessages = yield* Queue.unbounded<SDKMessage>();
      const processQueues: Array<Queue.Queue<SDKMessage>> = [];
      const processExits: Array<Deferred.Deferred<void>> = [];
      const processedMessages = new WeakMap<SDKMessage, Deferred.Deferred<void>>();
      const offerAndWait = Effect.fnUntraced(function* (
        message: SDKMessage,
        offered?: Deferred.Deferred<void>,
        messages?: Queue.Queue<SDKMessage>,
      ) {
        const processed = yield* Deferred.make<void>();
        processedMessages.set(message, processed);
        yield* Queue.offer(messages ?? processQueues.at(-1) ?? sdkMessages, message);
        if (offered !== undefined) yield* Deferred.succeed(offered, undefined);
        yield* Deferred.await(processed);
        // Drain the event collector scheduled by this frame before observing it.
        yield* Effect.yieldNow;
      });
      const messagesWithReceipts = (
        messages: Queue.Queue<SDKMessage>,
        exited: Deferred.Deferred<void>,
      ) =>
        Stream.fromQueue(messages).pipe(
          Stream.flatMap((message) =>
            Stream.make(message).pipe(
              // The next pull happens after runForEach finishes handling this frame.
              Stream.concat(
                Stream.fromEffect(
                  Effect.suspend(() => {
                    const processed = processedMessages.get(message);
                    return processed === undefined
                      ? Effect.void
                      : Deferred.succeed(processed, undefined);
                  }),
                ).pipe(Stream.drain),
              ),
            ),
          ),
          Stream.ensuring(Deferred.succeed(exited, undefined)),
        );
      const changes = yield* makeChangeSignal;
      const offeredMessages: Array<SDKUserMessage> = [];
      const permissionModeChanges: Array<string> = [];
      const renameCalls: Array<string> = [];
      const liveSelectionChanges: Array<unknown> = [];
      const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
        [];
      const continuationReceipts =
        yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
      const terminalReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>
        >();
      const subagentReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "subagent.updated" }>
        >();
      const runningReceipts = yield* Queue.unbounded<ProviderTurnId>();
      const systemNoticeReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn_item.updated" }>
        >();
      const runtimeRequestReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "runtime_request.updated" }>
        >();
      const planReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "plan.updated" }>
        >();
      const providerThreadReceipts =
        yield* Queue.unbounded<
          Extract<ProviderAdapter.ProviderAdapterEvent, { type: "provider_thread.updated" }>
        >();
      let openedOptions: ClaudeAdapter.ClaudeAgentSdkQueryOptions | undefined;
      const adapter = yield* ClaudeAdapter.makeClaudeAdapter({
        resolveSettings: NOOP_RESOLVE_SETTINGS,
        instanceId: ClaudeAdapter.CLAUDE_DEFAULT_INSTANCE_ID,
        settings: options?.settings ?? DEFAULT_CLAUDE_SETTINGS,
        ...(options?.modelCatalog === undefined ? {} : { modelCatalog: options.modelCatalog }),
        environment: options?.environment ?? {},
        attachmentsDir,
        fileSystem,
        path: yield* Path.Path,
        random: yield* SecureRandom.SecureRandom,
        idAllocator,
        ...(options?.onSessionInit ? { onSessionInit: options.onSessionInit } : {}),
        ...(options?.routeModelCatalog ? { routeModelCatalog: options.routeModelCatalog } : {}),
        continuationRequests: {
          offer: (request) =>
            Effect.sync(() => {
              continuationRequests.push(request);
            }).pipe(
              Effect.andThen(Queue.offer(continuationReceipts, request)),
              Effect.andThen(changes.notify),
            ),
        },
        queryRunner: {
          allocateSessionId:
            options?.allocateSessionId ??
            Effect.succeed(options?.nativeSessionId ?? WAKE_NATIVE_SESSION),
          open: (input) =>
            Effect.gen(function* () {
              openedOptions = input.options;
              const processMessages =
                options?.freshQueueOnReopen === true && processQueues.length > 0
                  ? yield* Queue.unbounded<SDKMessage>()
                  : sdkMessages;
              const exited = yield* Deferred.make<void>();
              processExits.push(exited);
              const messages = messagesWithReceipts(processMessages, exited);
              if (options?.freshQueueOnReopen === true && processQueues.length > 0) {
                processQueues.push(processMessages);
                return {
                  messages,
                  offer: (message: SDKUserMessage) =>
                    Effect.sync(() => {
                      offeredMessages.push(message);
                    }).pipe(Effect.andThen(changes.notify)),
                  setModel: () => Effect.void,
                  applyFlagSettings: () => Effect.void,
                  setPermissionMode: (mode) =>
                    Effect.sync(() => {
                      permissionModeChanges.push(mode);
                    }).pipe(
                      Effect.andThen(() => options?.setPermissionMode?.(mode) ?? Effect.void),
                    ),
                  renameSession: (title) =>
                    Effect.sync(() => {
                      renameCalls.push(title);
                    }).pipe(Effect.andThen(() => options?.renameSession?.(title) ?? Effect.void)),
                  hasListeningServer: Effect.succeed(false),
                  backgroundTasks: options?.backgroundTasks ?? (() => Effect.succeed(false)),
                  mcpServerStatus: options?.mcp?.mcpServerStatus ?? Effect.succeed([]),
                  readMcpResource: () => Effect.die("unexpected MCP resource read"),
                  callMcpTool: () => Effect.die("unexpected MCP tool call"),
                  mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                  mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                  reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                  listPermissionRules: Effect.die("unexpected permission rules read"),
                  stopTask: options?.stopTask ?? (() => Effect.void),
                  interrupt: Effect.void,
                  close: Queue.shutdown(processMessages),
                };
              }
              processQueues.push(sdkMessages);
              return {
                messages,
                offer: (message) =>
                  Effect.sync(() => {
                    offeredMessages.push(message);
                  }).pipe(
                    Effect.andThen(changes.notify),
                    Effect.andThen(options?.offer?.(message) ?? Effect.void),
                  ),
                setModel: (model) =>
                  Effect.sync(() => {
                    liveSelectionChanges.push({ model });
                  }).pipe(
                    Effect.andThen(() => options?.setModel?.(model, offerAndWait) ?? Effect.void),
                  ),
                applyFlagSettings: (settings) =>
                  Effect.sync(() => {
                    liveSelectionChanges.push(settings);
                  }).pipe(
                    Effect.andThen(() => options?.applyFlagSettings?.(settings) ?? Effect.void),
                  ),
                setPermissionMode: (mode) =>
                  Effect.sync(() => {
                    permissionModeChanges.push(mode);
                  }).pipe(Effect.andThen(() => options?.setPermissionMode?.(mode) ?? Effect.void)),
                renameSession: (title) =>
                  Effect.sync(() => {
                    renameCalls.push(title);
                  }).pipe(Effect.andThen(() => options?.renameSession?.(title) ?? Effect.void)),
                hasListeningServer: Effect.succeed(false),
                backgroundTasks: options?.backgroundTasks ?? (() => Effect.succeed(false)),
                mcpServerStatus: options?.mcp?.mcpServerStatus ?? Effect.succeed([]),
                readMcpResource:
                  options?.mcp?.readMcpResource ??
                  (() => Effect.die("unexpected MCP resource read")),
                callMcpTool:
                  options?.mcp?.callMcpTool ?? (() => Effect.die("unexpected MCP tool call")),
                mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
                mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
                reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
                listPermissionRules: options?.mcp?.listPermissionRules ?? Effect.succeed([]),
                stopTask: options?.stopTask ?? (() => Effect.void),
                interrupt: options?.interrupt ?? Effect.void,
                close: options?.close?.(sdkMessages) ?? Effect.void,
              };
            }),
          forkSession: options?.forkSession ?? (() => Effect.die("unused forkSession")),
          subagentLaunchToolUseId: () => Effect.succeed(options?.subagentLaunchToolUseId ?? null),
          subagentModel: () => Effect.succeed(options?.subagentModel ?? null),
          assertComplete: Effect.void,
        },
      });
      const threadId = ThreadId.make("thread-claude-wake");
      const runtimePolicy = options?.runtimePolicy ?? CLAUDE_TEST_RUNTIME_POLICY;
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-claude-wake"),
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy,
        promptSuggestions: Effect.succeed(options?.promptSuggestions === true),
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy,
      });
      const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
      yield* runtime.events.pipe(
        Stream.runForEach((event) =>
          Effect.gen(function* () {
            events.push(event);
            if (event.type === "subagent.updated") {
              yield* Queue.offer(subagentReceipts, event);
            }
            if (event.type === "provider_turn.updated" && event.providerTurn.status === "running") {
              yield* Queue.offer(runningReceipts, event.providerTurn.id);
            }
            if (event.type === "turn.terminal") {
              yield* Queue.offer(terminalReceipts, event);
            }
            if (event.type === "runtime_request.updated") {
              yield* Queue.offer(runtimeRequestReceipts, event);
            }
            if (event.type === "plan.updated") {
              yield* Queue.offer(planReceipts, event);
            }
            if (event.type === "provider_thread.updated") {
              yield* Queue.offer(providerThreadReceipts, event);
            }
            if (event.type === "turn_item.updated" && event.turnItem.type === "system_notice") {
              yield* Queue.offer(systemNoticeReceipts, event);
            }
            yield* changes.notify;
          }),
        ),
        Effect.forkScoped,
      );
      if (runtime.hasPendingBackgroundWork === undefined) {
        throw new Error("Claude adapter runtime must expose hasPendingBackgroundWork.");
      }
      const hasPendingBackgroundWork = runtime.hasPendingBackgroundWork;
      const terminalEvents = () =>
        events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
            event.type === "turn.terminal",
        );
      return {
        adapter,
        attachmentsDir,
        runtime,
        providerThread,
        threadId,
        sdkMessages,
        processQueues,
        processExits,
        offerAndWait,
        offeredMessages,
        promptUuid: (index: number) => {
          const uuid = offeredMessages[index]?.uuid;
          if (uuid === undefined) throw new Error(`No prompt offered at index ${index}.`);
          return uuid;
        },
        permissionModeChanges,
        renameCalls,
        liveSelectionChanges,
        continuationRequests,
        continuationReceipts,
        events,
        terminalReceipts,
        subagentReceipts,
        runningReceipts,
        systemNoticeReceipts,
        runtimeRequestReceipts,
        planReceipts,
        providerThreadReceipts,
        getOpenedOptions: () => openedOptions,
        terminalEvents,
        hasPendingBackgroundWork,
        until: changes.until,
        awaitTerminal: (count: number) => changes.until(() => terminalEvents().length >= count),
        awaitContinuation: (count: number) =>
          changes.until(() => continuationRequests.length >= count),
      };
    });

  const makeWakeHarness = makeWakeHarnessWithOptions();

  // regression: #15475 MCP title arriving after the tool starts must survive to completion
  it.effect(
    "retains A start and B resume causes without treating the original parent tool id as a response boundary",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          const now = yield* DateTime.now;
          const purposeA = {
            version: 1,
            scope: {
              type: "single",
              reference: {
                host: "github.com",
                repository: "example/repo",
                kind: "issue",
                number: 11,
              },
            },
            provenance: { type: "declared" },
          } as const;
          const purposeB = {
            ...purposeA,
            scope: { ...purposeA.scope, reference: { ...purposeA.scope.reference, number: 12 } },
          } as const;
          const call = (id: string, name: string, uuid: string) =>
            claudeSdkFrame({
              type: "assistant",
              parent_tool_use_id: null,
              uuid,
              session_id: WAKE_NATIVE_SESSION,
              message: {
                id: `msg_${uuid}`,
                role: "assistant",
                type: "message",
                model: "claude-sonnet-4-6",
                content: [
                  {
                    type: "tool_use",
                    id,
                    name,
                    input:
                      name === "Agent"
                        ? { prompt: "isolated native fixture", run_in_background: true }
                        : { to: "purpose-native-child", message: "continue" },
                  },
                ],
              },
            });
          const started = (toolUseId: string, uuid: string) =>
            claudeSdkFrame({
              type: "system",
              subtype: "task_started",
              task_id: "purpose-native-child",
              tool_use_id: toolUseId,
              task_type: "local_agent",
              is_backgrounded: true,
              description: "fixture child",
              prompt: "fixture",
              uuid,
              session_id: WAKE_NATIVE_SESSION,
            });
          const ended = (toolUseId: string, uuid: string) =>
            claudeSdkFrame({
              type: "system",
              subtype: "task_notification",
              task_id: "purpose-native-child",
              tool_use_id: toolUseId,
              status: "completed",
              output_file: "/tmp/purpose-native-fixture",
              summary: "fixture ended",
              uuid,
              session_id: WAKE_NATIVE_SESSION,
            });
          yield* harness.runtime.startTurn({
            ...makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("purpose-native-a"),
              text: "fixture A",
              attachments: [],
            }),
            purpose: purposeA,
          });
          const agentCall = call(
            "purpose-native-launch",
            "Agent",
            "00000000-0000-4000-8000-000000001001",
          );
          yield* harness.offerAndWait(
            claudeSdkFrame({ ...agentCall, user_message_uuid: harness.promptUuid(0) }),
          );
          yield* harness.offerAndWait(
            started("purpose-native-launch", "00000000-0000-4000-8000-000000001002"),
          );
          yield* harness.offerAndWait(
            ended("purpose-native-launch", "00000000-0000-4000-8000-000000001003"),
          );
          yield* harness.offerAndWait(
            makeResultFrame({ uuid: "00000000-0000-4000-8000-000000001004", result: "A ended" }),
          );
          yield* Queue.take(harness.terminalReceipts);
          yield* harness.runtime.startTurn({
            ...makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("purpose-native-b"),
              providerTurnOrdinal: 2,
              text: "fixture B",
              attachments: [],
            }),
            purpose: purposeB,
          });
          yield* harness.offerAndWait(
            claudeSdkFrame({
              ...call(
                "purpose-native-resume",
                "SendMessage",
                "00000000-0000-4000-8000-000000001005",
              ),
              user_message_uuid: harness.promptUuid(1),
            }),
          );
          yield* harness.offerAndWait(
            started("purpose-native-resume", "00000000-0000-4000-8000-000000001006"),
          );
          // Reused child frames retain A's parent_tool_use_id. They prove no B response boundary.
          for (const frame of makeSubagentAssistantFrames({
            parentToolUseId: "purpose-native-launch",
            uuid: "00000000-0000-4000-8000-000000001007",
            text: "fixture resumed response",
            bashToolUseId: "purpose-native-child-command",
          }))
            yield* harness.offerAndWait(frame);
          yield* harness.offerAndWait(
            ended("purpose-native-resume", "00000000-0000-4000-8000-000000001008"),
          );
          const task = harness.events.findLast((event) => event.type === "subagent.updated");
          assert.equal(task?.type, "subagent.updated");
          if (task?.type !== "subagent.updated") return;
          assert.deepEqual(
            task.subagent.nativeSegments?.map((segment) => [
              segment.kind,
              segment.nativeOperationId,
              segment.purpose.scope,
              segment.boundary.state,
              segment.usageFinality,
            ]),
            [
              ["start", "purpose-native-launch", purposeA.scope, "unresolved", "unreconciled"],
              ["resume", "purpose-native-resume", purposeB.scope, "unresolved", "unreconciled"],
            ],
          );
          assert.equal(task.subagent.nativeSegments?.[1]?.source.type, "app_run");
          yield* harness.offerAndWait(
            makeResultFrame({ uuid: "00000000-0000-4000-8000-000000001009", result: "B ended" }),
          );
          yield* Queue.take(harness.terminalReceipts);
          const turns = harness.events.filter((event) => event.type === "provider_turn.updated");
          assert.isTrue(
            turns.some(
              (event) =>
                event.type === "provider_turn.updated" &&
                event.providerTurn.nativeInputs?.some(
                  (input) =>
                    input.validation === "claude_prompt_echo" &&
                    input.nativeId === harness.promptUuid(0),
                ),
            ),
          );
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect(
    "retains A background evidence consumed during B after duplicate notices and an empty roster",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          const now = yield* DateTime.now;
          const purposeA = {
            version: 1,
            scope: {
              type: "single",
              reference: {
                host: "github.com",
                repository: "example/repo",
                kind: "issue",
                number: 11,
              },
            },
            provenance: { type: "declared" },
          } as const;
          const purposeB = {
            ...purposeA,
            scope: { ...purposeA.scope, reference: { ...purposeA.scope.reference, number: 12 } },
          } as const;
          let sequence = 2000;
          const uuid = () => `00000000-0000-4000-8000-${String(++sequence).padStart(12, "0")}`;
          const inputA = {
            ...makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("background-purpose-a"),
              text: "A fixture",
              attachments: [],
            }),
            purpose: purposeA,
          };
          yield* harness.runtime.startTurn(inputA);
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "assistant",
              parent_tool_use_id: null,
              uuid: uuid(),
              session_id: WAKE_NATIVE_SESSION,
              user_message_uuid: harness.promptUuid(0),
              message: {
                id: "msg_background_purpose_a",
                role: "assistant",
                type: "message",
                model: "claude-sonnet-4-6",
                content: [
                  {
                    type: "tool_use",
                    id: "background-call-a",
                    name: "Bash",
                    input: { command: "isolated fixture", run_in_background: true },
                  },
                ],
              },
            }),
          );
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "system",
              subtype: "task_started",
              task_id: "background-a",
              tool_use_id: "background-call-a",
              task_type: "local_bash",
              is_backgrounded: true,
              description: "A fixture",
              uuid: uuid(),
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
          yield* harness.offerAndWait(makeResultFrame({ uuid: uuid(), result: "A root ended" }));
          yield* Queue.take(harness.terminalReceipts);
          const inputB = {
            ...makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("background-purpose-b"),
              providerTurnOrdinal: 2,
              text: "B fixture",
              attachments: [],
            }),
            purpose: purposeB,
          };
          yield* harness.runtime.startTurn(inputB);
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "assistant",
              parent_tool_use_id: null,
              uuid: uuid(),
              session_id: WAKE_NATIVE_SESSION,
              user_message_uuid: harness.promptUuid(1),
              message: {
                id: "msg_background_purpose_b",
                role: "assistant",
                type: "message",
                model: "claude-sonnet-4-6",
                content: [{ type: "text", text: "B is active" }],
              },
            }),
          );
          const notice = claudeSdkFrame({
            type: "system",
            subtype: "task_notification",
            task_id: "background-a",
            tool_use_id: "background-call-a",
            status: "completed",
            output_file: "/tmp/isolated-purpose-fixture",
            summary: "A ended during B",
            uuid: uuid(),
            session_id: WAKE_NATIVE_SESSION,
          });
          yield* harness.offerAndWait(notice);
          yield* harness.offerAndWait(notice);
          yield* harness.offerAndWait(
            claudeSdkFrame({
              type: "system",
              subtype: "background_tasks_changed",
              tasks: [],
              uuid: uuid(),
              session_id: WAKE_NATIVE_SESSION,
            }),
          );
          const latest = harness.events.findLast(
            (event) => event.type === "provider_thread.updated",
          );
          assert.equal(latest?.type, "provider_thread.updated");
          if (latest?.type !== "provider_thread.updated") return;
          const operation = latest.providerThread.nativeOperations?.find(
            (entry) => entry.nativeChildId === "background-a",
          );
          assert.deepEqual(operation?.purpose, purposeA);
          assert.deepEqual(operation?.source, {
            type: "app_run",
            threadId: harness.threadId,
            runId: inputA.runId,
          });
          assert.equal(operation?.status, "ended");
          assert.equal(operation?.boundary.state, "unresolved");
          assert.equal(operation?.usageFinality, "unreconciled");
          assert.lengthOf(operation?.noticeIds ?? [], 1);
          assert.include(operation?.wakeDispositions ?? [], "consumed_in_active");
          assert.isEmpty(harness.continuationRequests);
          const turnB = harness.events.findLast((event) => event.type === "provider_turn.updated");
          assert.equal(turnB?.type, "provider_turn.updated");
          if (turnB?.type === "provider_turn.updated")
            assert.deepEqual(
              turnB.providerTurn.nativeInputs?.map((input) => input.nativeId),
              [harness.promptUuid(1)],
            );
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect.each([
    { extraPlugins: [], expectedStatus: "observed_retained" },
    { extraPlugins: ["unknown-plugin"], expectedStatus: "observed_unexpected" },
  ] as const)(
    "receipts native builtin plugin IDs as retained and flags unknown plugins: $expectedStatus",
    ({ extraPlugins, expectedStatus }) =>
      Effect.gen(function* () {
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          ...CLAUDE_TEST_RUNTIME_POLICY,
          bare: { additions: [] },
        });
        const harness = yield* makeWakeHarnessWithOptions({ runtimePolicy });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-bare-plugin-inventory"),
            text: "Run the task.",
            attachments: [],
            runtimePolicy,
          }),
        );
        const builtinPlugins = [
          "cc-plugin-agents-md",
          "cc-plugin-telemetry",
          "cc-plugin-plugin-authoring",
        ];
        const plugins = [...builtinPlugins, ...extraPlugins];
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "init",
            uuid: "00000000-0000-4000-8000-000000000111",
            session_id: WAKE_NATIVE_SESSION,
            permissionMode: "bypassPermissions",
            tools: ["Bash", "Read", "Write", "Edit", "Glob", "Grep"],
            skills: [],
            plugins: plugins.map((name) => ({ name, path: `/builtin/${name}` })),
            mcp_servers: [],
            slash_commands: [],
          }),
        );
        const getBareReceipt = harness.runtime.getBareReceipt;
        if (getBareReceipt === undefined) throw new Error("Bare Claude session has no receipt.");
        const receipt = yield* getBareReceipt(harness.providerThread);
        const inventory = receipt.evidence.find((entry) => entry.category === "plugins");
        assert.equal(inventory?.status, expectedStatus);
        assert.deepEqual(inventory?.identities, plugins);
        assert.include(inventory?.source, "observed after prompt offered");
        assert.include(inventory?.source, "pre-inference timing not certified");
        assert.include(receipt.knownRetained, `builtin plugins: ${builtinPlugins.join(", ")}`);
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    {
      environment: {},
      expected: { CLAUDE_CODE_ELEGANT_MEADOW: "1", CLAUDE_CODE_TETHER_LIVE: "0" },
    },
    {
      environment: {
        CLAUDE_CODE_ELEGANT_MEADOW: "0",
        CLAUDE_CODE_TETHER_LIVE: "1",
        CLAUDE_CODE_EXTRA_BODY: '{"messages":[]}',
      },
      expected: {
        CLAUDE_CODE_ELEGANT_MEADOW: "0",
        CLAUDE_CODE_TETHER_LIVE: "1",
        CLAUDE_CODE_EXTRA_BODY: '{"messages":[]}',
      },
    },
  ])(
    "applies ContextMD recording defaults at the agent-session query seam: $environment",
    ({ environment, expected }) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarnessWithOptions({ environment });
        const now = yield* DateTime.now;
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-shown-environment"),
            text: "Continue.",
            attachments: [],
          }),
        );
        assert.deepEqual(harness.getOpenedOptions()?.env, expected);
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({ uuid: "recording-result", result: "done" }),
        );
        yield* Queue.take(harness.terminalReceipts);
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    "restart",
    "Stop",
    "rejected interrupt",
    "unacknowledged interrupt",
    "failed close",
  ] as const)("closes the captured Claude query for %s", (operation) =>
    Effect.scoped(
      Effect.gen(function* () {
        let closes = 0;
        let interrupts = 0;
        const interruptStarted = yield* Deferred.make<void>();
        const harness = yield* makeWakeHarnessWithOptions({
          interrupt: Effect.gen(function* () {
            interrupts++;
            yield* Deferred.succeed(interruptStarted, undefined);
            if (operation === "rejected interrupt")
              return yield* new ClaudeAdapter.ClaudeAgentSdkQueryRunnerError({
                method: "interrupt",
                cause: "rejected",
              });
            if (operation === "unacknowledged interrupt") return yield* Effect.never;
          }),
          close: (messages) =>
            Effect.gen(function* () {
              closes++;
              if (operation === "failed close" && closes === 1)
                return yield* new ClaudeAdapter.ClaudeAgentSdkQueryRunnerError({
                  method: "close",
                  cause: "not closed",
                });
              yield* Queue.shutdown(messages);
            }),
        });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("urgent-interrupt"),
            text: "Hold the command",
            attachments: [],
          }),
        );
        const providerTurnId = yield* Queue.take(harness.runningReceipts);
        const interrupt = harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId,
          ...(operation === "Stop" ? { requestRuntimeRestart: true } : {}),
        });
        if (operation === "failed close") {
          const error = yield* interrupt.pipe(Effect.flip);
          assert.equal(error._tag, "ProviderAdapterInterruptError");
          assert.equal(harness.offeredMessages.length, 1);
        } else {
          const fiber = yield* interrupt.pipe(Effect.forkChild);
          yield* Deferred.await(interruptStarted);
          if (operation === "unacknowledged interrupt") yield* TestClock.adjust("10 seconds");
          yield* Fiber.join(fiber);
          const terminal = yield* Queue.take(harness.terminalReceipts);
          assert.equal(terminal.status, "interrupted");
          assert.equal(terminal.backgroundWork, "ended");
          assert.equal(harness.terminalEvents().length, 1);
        }
        assert.equal(interrupts, 1);
        assert.equal(closes, 1);
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect("names an expired Claude login instead of the terminal API error", () =>
    Effect.gen(function* () {
      const configDir = "/synthetic/Claude config";
      // The adapter resolves the cwd on the host, which adds a drive letter on Windows.
      const cwd = NodePath.resolve("/synthetic/project");
      const harness = yield* makeWakeHarnessWithOptions({
        environment: { CLAUDE_CONFIG_DIR: configDir },
      });
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make("attempt-claude-auth-failure"),
          text: "Continue.",
          attachments: [],
          runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
            runtimeMode: "full-access",
            interactionMode: "default",
            cwd,
          }),
        }),
      );
      yield* Queue.offerAll(harness.sdkMessages, [
        makeAssistantErrorFrame({
          uuid: "00000000-0000-4000-8000-000000000606",
          error: "authentication_failed",
        }),
        makeResultFrame({
          uuid: "00000000-0000-4000-8000-000000000607",
          result: "API Error: 401 Credentials expired.",
          terminalReason: "api_error",
        }),
      ]);

      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.include(terminal.failure.message, "run `claude auth login`");
      assert.include(terminal.failure.message, configDir);
      assert.include(terminal.failure.message, JSON.stringify(cwd));
      assert.notInclude(terminal.failure.message, "repeated API errors");
      assert.equal(terminal.failure.class, "provider_error");
      assert.equal(terminal.failure.retryable, null);
    }).pipe(Effect.provide(layerAdapterTest)),
  );

  it.effect.each([
    { name: "parent limit", parentErrors: ["rate_limit"], expectedLimit: true },
    {
      name: "parent limit then parent response",
      parentErrors: ["rate_limit", "ok"],
      expectedLimit: false,
    },
  ])("classifies retried terminal API failures after $name", ({ parentErrors, expectedLimit }) =>
    Effect.gen(function* () {
      const harness = yield* makeWakeHarness;
      const now = yield* DateTime.now;
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now,
          attemptId: RunAttemptId.make(`attempt-claude-retry-${parentErrors.join("-")}`),
          text: "Continue.",
          attachments: [],
        }),
      );
      for (const [index, evidence] of parentErrors.entries()) {
        yield* Queue.offer(
          harness.sdkMessages,
          makeAssistantErrorFrame({
            uuid: `00000000-0000-4000-8000-00000000062${index}`,
            error: evidence.includes("limit") ? "rate_limit" : undefined,
            parentToolUseId: evidence.startsWith("nested") ? "nested-tool" : null,
            ...(evidence.includes("limit")
              ? {
                  apiErrorParams: {
                    rate_limit_info: {
                      status: "rejected",
                      rateLimitType: "five_hour",
                      resetsAt: 1790298600,
                    },
                  },
                }
              : {}),
          }),
        );
      }
      yield* Queue.offer(
        harness.sdkMessages,
        makeResultFrame({
          uuid: "00000000-0000-4000-8000-000000000629",
          result: "API Error",
          isError: true,
          terminalReason: "api_error",
        }),
      );

      const terminal = yield* Queue.take(harness.terminalReceipts);
      assert.equal(terminal.status, "failed");
      if (terminal.status !== "failed") return;
      assert.equal(terminal.failure.class, expectedLimit ? "usage_limit" : "transport_error");
      assert.equal(
        terminal.failure.resetAt,
        expectedLimit ? "2026-09-25T01:10:00.000Z" : undefined,
      );
      assert.equal(
        terminal.failure.message,
        expectedLimit
          ? "Claude usage limit reached. Send the message again once the limit resets."
          : "Claude gave up after repeated API errors.",
      );
    }).pipe(Effect.provide(layerAdapterTest)),
  );

  const usageSnapshotFrame = (id: string, uuid: string, usage: unknown) =>
    claudeSdkFrame({
      type: "assistant",
      message: {
        model: "claude-sonnet-4-6",
        id,
        type: "message",
        role: "assistant",
        content: [{ type: "text", text: "Working." }],
        stop_reason: null,
        stop_sequence: null,
        usage,
      },
      parent_tool_use_id: null,
      uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  const zeroUsage = {
    input_tokens: 0,
    output_tokens: 0,
    cache_creation_input_tokens: 0,
    cache_read_input_tokens: 0,
  };

  const reportedContextTokens = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
    events.flatMap((event) =>
      event.type === "provider_turn.updated" && event.providerTurn.tokenUsage
        ? [event.providerTurn.tokenUsage.usedTokens]
        : [],
    );

  it.effect.each([
    {
      settingsAdmission: "ordinary ambient settings",
      bare: false,
      autoCompactWindow: "",
      model: "claude-sonnet-4-6",
      userSettings: '{"autoCompactWindow":150000}',
      projectSettings: '{"autoCompactWindow":150000}',
      threshold: 117_000,
    },
    {
      settingsAdmission: "bare excludes ambient settings",
      bare: true,
      autoCompactWindow: "",
      model: "claude-sonnet-4-6",
      userSettings: '{"autoCompactWindow":150000}',
      projectSettings: '{"autoCompactWindow":150000}',
      threshold: undefined,
    },
    {
      settingsAdmission: "bare retains explicit adapter settings",
      bare: true,
      autoCompactWindow: "150000",
      model: "claude-sonnet-4-6",
      userSettings: '{"autoCompactWindow":150000}',
      projectSettings: '{"autoCompactWindow":150000}',
      threshold: 117_000,
    },
    {
      settingsAdmission: "bare retains explicit launch settings",
      bare: true,
      autoCompactWindow: "",
      model: "claude-sonnet-4-6",
      userSettings: '{"autoCompactWindow":180000}',
      projectSettings: '{"autoCompactWindow":180000}',
      launchArgs: `--settings '{"autoCompactWindow":150000}'`,
      nativeCompactWindow: 150_000,
      threshold: 117_000,
    },
    { autoCompactWindow: "", model: "claude-sonnet-4-6", threshold: undefined },
    { autoCompactWindow: "150000", model: "claude-sonnet-4-6", threshold: 117_000 },
    { autoCompactWindow: "200000", model: "claude-sonnet-4-6", threshold: undefined },
    { autoCompactWindow: "650000", model: "claude-sonnet-4-6", threshold: undefined },
    { autoCompactWindow: "650000", model: "uncatalogued-model", threshold: 617_000 },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "300000",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      threshold: 267_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      projectSettings: '{"autoCompactWindow":400000}',
      threshold: 367_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings:
        '{"autoCompactWindow":500000,"modelSettings":{"claude-opus-5-5":{"autoCompactWindow":450000}}}',
      threshold: 417_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      projectSettings: '{"modelSettings":{"claude-opus-5-5":{"autoCompactWindow":"auto"}}}',
      threshold: undefined,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      launchArgs: `--settings '{"autoCompactWindow":350000}'`,
      threshold: 317_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":"invalid"}',
      threshold: undefined,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000,}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{/* invalid */ "autoCompactWindow":500000}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000,"modelSettings":null}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      projectSettings: '{"autoCompactWindow":"auto"}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":500000}',
      projectSettings: '{"autoCompactWindow":50000}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings:
        '{"autoCompactWindow":500000,"modelSettings":{"claude-opus-5-5":{"autoCompactWindow":50000}}}',
      threshold: 467_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"env":{"CLAUDE_CODE_AUTO_COMPACT_WINDOW":"300000"}}',
      threshold: 267_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      environment: { CLAUDE_CODE_AUTO_COMPACT_WINDOW: "300000" },
      threshold: 267_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"env":{"CLAUDE_CODE_AUTO_COMPACT_WINDOW":"400k"}}',
      threshold: 367_000,
    },
    {
      autoCompactWindow: "",
      model: "claude-opus-5-5",
      userSettings: '{"autoCompactWindow":400000,"autoCompactEnabled":false}',
      threshold: undefined,
    },
    {
      autoCompactWindow: "400000",
      model: "claude-opus-5-5",
      environment: { DISABLE_AUTO_COMPACT: "1" },
      threshold: undefined,
    },
  ])(
    "ignores stale snapshots after compaction and reports threshold $autoCompactWindow for $model $settingsAdmission",
    ({
      autoCompactWindow,
      model,
      threshold,
      userSettings,
      projectSettings,
      launchArgs,
      environment,
      bare,
      settingsAdmission,
      nativeCompactWindow,
    }) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const home = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-compact-" });
        const project = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-compact-" });
        if (userSettings !== undefined) {
          yield* fileSystem.writeFileString(path.join(home, "settings.json"), userSettings);
        }
        if (projectSettings !== undefined) {
          yield* fileSystem.makeDirectory(path.join(project, ".claude"));
          yield* fileSystem.writeFileString(
            path.join(project, ".claude", "settings.json"),
            projectSettings,
          );
        }
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          ...CLAUDE_TEST_RUNTIME_POLICY,
          cwd: project,
          ...(bare === true ? { bare: { additions: [] } } : {}),
        });
        const harness = yield* makeWakeHarnessWithOptions({
          runtimePolicy,
          settings: {
            ...DEFAULT_CLAUDE_SETTINGS,
            autoCompactWindow,
            homePath: home,
            launchArgs: launchArgs ?? "",
          },
          ...(environment === undefined ? {} : { environment }),
        });
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-snapshot-usage-compaction"),
            text: "Continue.",
            attachments: [],
            modelSelection: { ...CLAUDE_TEST_MODEL_SELECTION, model },
            runtimePolicy,
          }),
        );
        const usage = { ...zeroUsage, input_tokens: 1_000, output_tokens: 75 };
        const frames = [
          usageSnapshotFrame("msg_fallback", "00000000-0000-4000-8000-000000000790", usage),
          claudeSdkFrame({
            type: "system",
            subtype: "compact_boundary",
            compact_metadata: { trigger: "auto", pre_tokens: 1_075, post_tokens: 400 },
            uuid: "00000000-0000-4000-8000-000000000791",
            session_id: WAKE_NATIVE_SESSION,
          }),
          usageSnapshotFrame("msg_fallback", "00000000-0000-4000-8000-000000000792", usage),
          // A new request after the boundary reports the compacted context.
          usageSnapshotFrame("msg_after", "00000000-0000-4000-8000-000000000793", {
            ...zeroUsage,
            input_tokens: 450,
            output_tokens: 10,
          }),
          makeResultFrame({ uuid: "00000000-0000-4000-8000-000000000794", result: "Done." }),
        ];
        for (const frame of frames) yield* Queue.offer(harness.sdkMessages, frame);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "completed");
        assert.deepEqual(reportedContextTokens(harness.events), [1_075, 400, 460]);
        if (settingsAdmission !== undefined) {
          const opened = harness.getOpenedOptions();
          assert.isDefined(opened);
          assert.deepEqual(opened?.settingSources, bare ? [] : undefined);
          const nativeWindow =
            typeof opened?.settings === "object" ? opened.settings.autoCompactWindow : undefined;
          assert.equal(
            nativeWindow,
            nativeCompactWindow ?? (autoCompactWindow === "" ? undefined : 150_000),
          );
        }
        assert.deepEqual(
          harness.events.flatMap((event) =>
            event.type === "provider_turn.updated" && event.providerTurn.tokenUsage
              ? [event.providerTurn.tokenUsage.autoCompactThreshold]
              : [],
          ),
          [threshold, threshold, threshold],
        );
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  describe("usage closure", () => {
    type Counters = readonly [
      input: number,
      cacheRead: number,
      cacheCreation: number,
      output: number,
    ];

    const usageOf = ([input, cacheRead, cacheCreation, output]: Counters) => ({
      input_tokens: input,
      output_tokens: output,
      cache_read_input_tokens: cacheRead,
      cache_creation_input_tokens: cacheCreation,
    });

    const ledgerOf = (byModel: Record<string, Counters>) =>
      Object.fromEntries(
        Object.entries(byModel).map(([model, [input, cacheRead, cacheCreation, output]]) => [
          model,
          {
            inputTokens: input,
            outputTokens: output,
            cacheReadInputTokens: cacheRead,
            cacheCreationInputTokens: cacheCreation,
            webSearchRequests: 0,
            costUSD: 0,
            contextWindow: 200_000,
            maxOutputTokens: 32_000,
          },
        ]),
      );

    const closed = {
      version: 1,
      state: "main_agent_only",
      witness: "process_ledger",
      uncountedCompactions: 0,
    } as const;

    const terminalTurns = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
      events.flatMap((event) =>
        event.type === "provider_turn.updated" && event.providerTurn.turnTokenUsage !== undefined
          ? [event.providerTurn]
          : [],
      );

    const SONNET = "claude-sonnet-4-6";

    const startClosureTurn = Effect.fnUntraced(function* (
      harness: Effect.Success<ReturnType<typeof makeWakeHarnessWithOptions>>,
      attempt: string,
      providerTurnOrdinal = 1,
    ) {
      yield* harness.runtime.startTurn(
        makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(attempt),
          text: "Measure this turn.",
          attachments: [],
          providerTurnOrdinal,
        }),
      );
    });

    const layer = layerAdapterTest;

    it.effect.each([
      {
        name: "the ledger Claude restored",
        restored: [3, 200, 100, 5] as Counters,
        otherUsage: { inputTokens: 0, outputTokens: 0 },
        closure: closed,
      },
      {
        name: "an older ledger record",
        restored: [1, 100, 50, 2] as Counters,
        otherUsage: undefined,
        closure: { version: 1, state: "open", reason: "ledger_baseline_unproven" } as const,
      },
    ])("measures the first turn after a restart against $name", (scenario) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const configDir = yield* fileSystem.makeTempDirectoryScoped({
          prefix: "t3-claude-restored-ledger-",
        });
        const harness = yield* makeWakeHarnessWithOptions({
          freshQueueOnReopen: true,
          environment: { CLAUDE_CONFIG_DIR: configDir },
        });
        yield* startClosureTurn(harness, "attempt-ledger-before-restart");
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009001", text: "One." }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009002",
            result: "One.",
            usage: usageOf([3, 200, 100, 5]),
            modelUsage: ledgerOf({ [SONNET]: [3, 200, 100, 5] }),
          }),
        );
        yield* harness.awaitTerminal(1);
        // Claude records the session's ledger in its transcript and restores it on resume.
        const projectDir = path.join(configDir, "projects", "-workspace");
        yield* fileSystem.makeDirectory(projectDir, { recursive: true });
        yield* fileSystem.writeFileString(
          path.join(projectDir, `${WAKE_NATIVE_SESSION}.jsonl`),
          `${JSON.stringify({
            type: "cost-state",
            sessionId: WAKE_NATIVE_SESSION,
            totalCostUSD: 0,
            modelUsage: ledgerOf({ [SONNET]: scenario.restored }),
          })}\n`,
        );
        yield* Queue.shutdown(harness.processQueues[0]!);
        yield* Deferred.await(harness.processExits[0]!);

        yield* startClosureTurn(harness, "attempt-ledger-after-restart", 2);
        assert.equal(harness.processQueues.length, 2);
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009003", text: "Two." }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009004",
            result: "Two.",
            usage: usageOf([1, 300, 20, 7]),
            modelUsage: ledgerOf({ [SONNET]: [4, 500, 120, 12] }),
          }),
        );
        yield* harness.awaitTerminal(2);
        const [first, second] = terminalTurns(harness.events);
        // The restored ledger holds the earlier session's usage, which is never other usage.
        assert.deepEqual(second?.turnTokenUsage?.otherUsage, scenario.otherUsage);
        assert.deepEqual(first?.usageClosure, closed);
        assert.deepEqual(first?.nativeResponseIds, ["msg_00000000-0000-4000-8000-000000009001"]);
        assert.deepEqual(second?.usageClosure, scenario.closure);
        assert.deepEqual(second?.nativeResponseIds, ["msg_00000000-0000-4000-8000-000000009003"]);
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect("closes a steered turn over the ledger growth of both segments", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const attemptId = RunAttemptId.make("attempt-closure-steer");
        const input = makeClaudeTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId,
          text: "Run the build.",
          attachments: [],
        });
        yield* harness.runtime.startTurn(input);
        yield* harness.runtime.steerTurn({
          threadId: harness.threadId,
          runId: input.runId,
          providerThread: harness.providerThread,
          providerTurnId: idAllocator.derive.providerTurn({
            driver: ClaudeAdapter.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${attemptId}`,
          }),
          message: {
            createdBy: "user",
            creationSource: "web",
            messageId: MessageId.make("message-closure-steer"),
            text: "Steer",
            attachments: [],
          },
        });
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009011", text: "Built." }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000009012",
              result: "Built.",
              usage: usageOf([2, 10, 30, 4]),
              modelUsage: ledgerOf({ [SONNET]: [2, 10, 30, 4] }),
            }),
            user_message_uuid: harness.promptUuid(0),
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "command_lifecycle",
            command_uuid: harness.promptUuid(1),
            state: "started",
            uuid: "00000000-0000-4000-8000-000000009013",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009014", text: "Done." }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000009015",
              result: "Done.",
              usage: usageOf([1, 40, 5, 6]),
              modelUsage: ledgerOf({ [SONNET]: [3, 50, 35, 10] }),
            }),
            user_message_uuid: harness.promptUuid(1),
          }),
        );
        yield* harness.awaitTerminal(1);
        const [turn] = terminalTurns(harness.events);
        assert.deepEqual(turn?.usageClosure, closed);
        assert.deepEqual(turn?.nativeResponseIds, [
          "msg_00000000-0000-4000-8000-000000009011",
          "msg_00000000-0000-4000-8000-000000009014",
        ]);
        assert.equal(turn?.turnTokenUsage?.inputTokens, 88);
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect("lists every main-agent response around an input Claude injects mid-turn", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* startClosureTurn(harness, "attempt-closure-injected");
        yield* harness.offerAndWait(wakeTaskStarted);
        yield* harness.offerAndWait(
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000009021",
            text: "Waiting.",
          }),
        );
        yield* harness.offerAndWait(wakeNotification);
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009022", text: "Done." }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009023",
            result: "Done.",
            usage: usageOf([2, 20, 10, 3]),
            modelUsage: ledgerOf({ [SONNET]: [2, 20, 10, 3] }),
          }),
        );
        yield* harness.awaitTerminal(1);
        const [turn] = terminalTurns(harness.events);
        assert.deepEqual(turn?.nativeResponseIds, [
          "msg_00000000-0000-4000-8000-000000009021",
          "msg_00000000-0000-4000-8000-000000009022",
        ]);
        // A finished shell command on the roster calls no model.
        assert.deepEqual(turn?.usageClosure, closed);
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect("leaves a turn open when it starts a subagent, and lists only root responses", () =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* startClosureTurn(harness, "attempt-closure-subagent");
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_started",
            task_id: "agent-closure",
            tool_use_id: "toolu_closure_agent",
            description: "Explore",
            task_type: "local_agent",
            uuid: "00000000-0000-4000-8000-000000009031",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            ...makeAssistantTextFrame({
              uuid: "00000000-0000-4000-8000-000000009032",
              text: "Child reply.",
            }),
            parent_tool_use_id: "toolu_closure_agent",
          }),
        );
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "task_notification",
            task_id: "agent-closure",
            tool_use_id: "toolu_closure_agent",
            status: "completed",
            output_file: "",
            summary: "Explored.",
            uuid: "00000000-0000-4000-8000-000000009033",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009034", text: "Done." }),
        );
        // Even a ledger that matches cannot speak for a child whose usage Claude may not report yet.
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009035",
            result: "Done.",
            usage: usageOf([2, 0, 0, 3]),
            modelUsage: ledgerOf({ [SONNET]: [2, 0, 0, 3] }),
          }),
        );
        yield* harness.awaitTerminal(1);
        const [turn] = terminalTurns(harness.events);
        assert.deepEqual(turn?.usageClosure, {
          version: 1,
          state: "open",
          reason: "native_child_observed",
        });
        assert.deepEqual(turn?.nativeResponseIds, ["msg_00000000-0000-4000-8000-000000009034"]);
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect.each([
      {
        name: "a task of unknown type",
        task: { task_id: "roster-only-task", description: "Unknown work" },
        closure: { version: 1, state: "open", reason: "native_child_running" } as const,
      },
      {
        name: "a shell command",
        task: { task_id: "roster-only-bash", task_type: "local_bash", description: "sleep 60" },
        closure: closed,
      },
    ])("judges a roster-only entry that is $name", (scenario) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* startClosureTurn(harness, "attempt-closure-roster");
        yield* harness.offerAndWait(
          claudeSdkFrame({
            type: "system",
            subtype: "background_tasks_changed",
            tasks: [scenario.task],
            uuid: "00000000-0000-4000-8000-000000009041",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009043", text: "Done." }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009042",
            result: "Done.",
            usage: usageOf([2, 0, 0, 3]),
            modelUsage: ledgerOf({ [SONNET]: [2, 0, 0, 3] }),
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.deepEqual(terminalTurns(harness.events)[0]?.usageClosure, scenario.closure);
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect(
      "leaves a turn open when Claude may spend a call on prompt suggestions after it",
      () =>
        Effect.gen(function* () {
          const harness = yield* makeWakeHarnessWithOptions({ promptSuggestions: true });
          yield* startClosureTurn(harness, "attempt-closure-suggestions");
          yield* harness.offerAndWait(
            makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009061", text: "Done." }),
          );
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000009062",
              result: "Done.",
              usage: usageOf([2, 0, 0, 3]),
              modelUsage: ledgerOf({ [SONNET]: [2, 0, 0, 3] }),
            }),
          );
          yield* harness.awaitTerminal(1);
          assert.deepEqual(terminalTurns(harness.events)[0]?.usageClosure, {
            version: 1,
            state: "open",
            reason: "prompt_suggestion_sampled",
          });
        }).pipe(Effect.scoped, Effect.provide(layer)),
    );

    it.effect.each([
      {
        name: "compaction or auxiliary work",
        ledger: { [SONNET]: [2, 0, 900, 40] as Counters },
        reason: "ledger_mismatch" as const,
      },
      {
        name: "another model",
        ledger: {
          [SONNET]: [2, 0, 0, 3] as Counters,
          "claude-haiku-4-5": [1, 0, 0, 1] as Counters,
        },
        reason: "ledger_growth_outside_root_model" as const,
      },
    ])("leaves a turn open when the ledger grew by $name", (scenario) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* startClosureTurn(harness, "attempt-closure-ledger");
        yield* harness.offerAndWait(
          makeAssistantTextFrame({ uuid: "00000000-0000-4000-8000-000000009051", text: "Done." }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000009052",
            result: "Done.",
            usage: usageOf([2, 0, 0, 3]),
            modelUsage: ledgerOf(scenario.ledger),
          }),
        );
        yield* harness.awaitTerminal(1);
        assert.deepEqual(terminalTurns(harness.events)[0]?.usageClosure, {
          version: 1,
          state: "open",
          reason: scenario.reason,
        });
      }).pipe(Effect.scoped, Effect.provide(layer)),
    );
  });
  it.effect.each(["api_error", "overloaded_status"] as const)(
    "fails a success-shaped Claude result with %s",
    (terminalReason) =>
      Effect.scoped(
        Effect.gen(function* () {
          const harness = yield* makeWakeHarness;
          const now = yield* DateTime.now;
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("attempt-structured-terminal-failure"),
              text: "Complete the task.",
              attachments: [],
            }),
          );
          yield* Queue.offer(
            harness.sdkMessages,
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000205",
              result: "Provider failure details.",
              isError: false,
              ...(terminalReason === "overloaded_status"
                ? { apiErrorStatus: 529 }
                : { terminalReason }),
            }),
          );
          const terminal = yield* Queue.take(harness.terminalReceipts);
          assert.equal(terminal.status, "failed");
          if (terminal.status !== "failed") return;
          assert.isNotEmpty(terminal.failure.message);
          // Fork: an API error without a status is a retryable transport failure.
          assert.equal(
            terminal.failure.class,
            terminalReason === "api_error" ? "transport_error" : "provider_error",
          );
          if (terminalReason === "api_error") assert.equal(terminal.failure.retryable, true);
          assert.isFalse(
            harness.events.some(
              (event) =>
                event.type === "message.updated" &&
                event.message.text === "Provider failure details.",
            ),
          );
          assert.equal(
            terminal.failure.code,
            terminalReason === "overloaded_status" ? "api_error_529" : terminalReason,
          );
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  const providerThreadRosterEvents = (
    events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
  ) =>
    events.filter(
      (
        event,
      ): event is Extract<
        ProviderAdapter.ProviderAdapterEvent,
        { type: "provider_thread.updated" }
      > => event.type === "provider_thread.updated",
    );

  const publishedRoster = (harness: Effect.Success<typeof makeWakeHarness>) =>
    providerThreadRosterEvents(harness.events).at(-1)?.providerThread.pendingBackgroundTasks ?? [];

  it.effect.each([
    { alongside: "nothing", promptFirst: false },
    { alongside: "a subagent", promptFirst: false },
    { alongside: "a running Monitor", promptFirst: false },
    { alongside: "a running Monitor", promptFirst: true },
  ] as const)(
    "a task that finishes during the turn's last model request keeps the session for its wake turn (alongside $alongside, prompt first=$promptFirst)",
    ({ alongside, promptFirst }) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* harness.runtime.startTurn({
          ...makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-mid-turn-notification"),
            text: "Run the sleep in the background, then write the long reply.",
            attachments: [],
          }),
          purpose: wakePurpose,
        });
        yield* Queue.offer(harness.sdkMessages, {
          ...wakeToolCall,
          user_message_uuid: harness.promptUuid(0),
        } as SDKMessage);
        yield* Queue.offer(harness.sdkMessages, wakeTaskStarted);
        const otherTaskId = "owed-wake-other";
        const otherToolUseId = "toolu_owed_wake_other";
        if (alongside !== "nothing") {
          yield* Queue.offer(
            harness.sdkMessages,
            claudeSdkFrame({
              ...wakeToolCall,
              message: {
                model: "claude-sonnet-4-6",
                id: "msg_owed_wake_other",
                type: "message",
                role: "assistant",
                content: [
                  {
                    type: "tool_use",
                    id: otherToolUseId,
                    name: alongside === "a subagent" ? "Agent" : "Monitor",
                    input: { description: "other work", command: "./mutate.sh", prompt: "Look." },
                  },
                ],
              },
              uuid: "00000000-0000-4000-8000-000000002602",
            }),
          );
          yield* Queue.offer(
            harness.sdkMessages,
            claudeSdkFrame({
              ...wakeTaskStarted,
              task_id: otherTaskId,
              tool_use_id: otherToolUseId,
              task_type: alongside === "a subagent" ? "local_agent" : "local_bash",
              uuid: "00000000-0000-4000-8000-000000002603",
            }),
          );
        }
        if (alongside === "a subagent") {
          yield* Queue.offer(
            harness.sdkMessages,
            claudeSdkFrame({
              ...wakeNotification,
              task_id: otherTaskId,
              tool_use_id: otherToolUseId,
              uuid: "00000000-0000-4000-8000-000000002604",
            }),
          );
        }
        // The command finishes while the final reply streams; no tool step follows, so Claude
        // Code holds the notice and starts its own turn for it right after `result`.
        yield* Queue.offer(harness.sdkMessages, wakeNotification);
        yield* Queue.offer(
          harness.sdkMessages,
          makeAssistantTextFrame({
            uuid: "00000000-0000-4000-8000-000000002601",
            text: "one\ntwo\nthree",
          }),
        );
        yield* Queue.offer(harness.sdkMessages, turnOneResult);
        yield* harness.awaitTerminal(1);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
        assert.isTrue(
          yield* harness.hasPendingBackgroundWork,
          "the notice reached Claude after its last request, so a wake turn is still owed",
        );
        assert.deepStrictEqual(
          publishedRoster(harness).map((task) => task.taskId),
          [...(alongside === "a running Monitor" ? [otherTaskId] : []), WAKE_TASK_ID],
        );

        if (promptFirst) {
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-claude-mid-turn-notification-prompt"),
              text: "What else is running?",
              attachments: [],
              providerTurnOrdinal: 2,
            }),
          );
        }
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.offerAndWait(wakeAssistant);
        if (promptFirst) yield* harness.offerAndWait(wakeResult);
        yield* harness.awaitContinuation(1);
        const nativeCauses = harness.continuationRequests[0]?.nativeCauses;
        // A Monitor event opens the same bare turn, so the wake cannot be traced to the notice.
        if (alongside === "a running Monitor") {
          assert.deepEqual(nativeCauses, []);
          return;
        }
        const command = {
          operationId: `${WAKE_NATIVE_SESSION}:${WAKE_TASK_ID}:${WAKE_TOOL_USE_ID}`,
          purpose: wakePurpose,
        };
        if (alongside === "a subagent") {
          assert.lengthOf(nativeCauses ?? [], 2);
          assert.include(nativeCauses?.[0]?.operationId, otherTaskId);
          assert.deepEqual(nativeCauses?.[0]?.purpose, wakePurpose);
          assert.deepEqual(nativeCauses?.[1], command);
          return;
        }
        assert.deepEqual(nativeCauses, [command]);
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-mid-turn-notification-wake"),
            text: "Background task completed.",
            attachments: [],
            providerTurnOrdinal: 2,
            messageCreatedBy: "agent",
            messageCreationSource: "provider",
          }),
        );
        yield* harness.offerAndWait(wakeResult);
        yield* harness.awaitTerminal(2);
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
        assert.deepStrictEqual(publishedRoster(harness), []);
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  // regression: #1105 a command that outran its timeout woke a run without its task's purpose.
  it.effect.each([true, false])(
    "a foreground command Claude moved to the background wakes with its run's purpose (call observed=%s)",
    (callObserved) =>
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        yield* harness.runtime.startTurn({
          ...makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-moved-command"),
            text: "Run the retention dry run.",
            attachments: [],
          }),
          purpose: wakePurpose,
        });
        const roster = (tasks: ReadonlyArray<unknown>, uuid: string) =>
          claudeSdkFrame({
            type: "system",
            subtype: "background_tasks_changed",
            tasks,
            uuid,
            session_id: WAKE_NATIVE_SESSION,
          });
        if (callObserved) yield* harness.offerAndWait(wakeToolCall);
        yield* harness.offerAndWait(claudeSdkFrame({ ...wakeTaskStarted, is_backgrounded: false }));
        yield* harness.offerAndWait(
          roster(
            [
              {
                task_id: WAKE_TASK_ID,
                task_type: "local_bash",
                description: WAKE_TASK_DESCRIPTION,
              },
            ],
            "00000000-0000-4000-8000-000000002621",
          ),
        );
        yield* harness.offerAndWait(turnOneResult);
        yield* harness.awaitTerminal(1);
        yield* harness.offerAndWait(wakeNotification);
        yield* harness.offerAndWait(roster([], "00000000-0000-4000-8000-000000002622"));
        yield* harness.offerAndWait(wakeTurnInit);
        yield* harness.awaitContinuation(1);
        assert.deepEqual(harness.continuationRequests[0]?.nativeCauses, [
          {
            operationId: `${WAKE_NATIVE_SESSION}:${WAKE_TASK_ID}:${WAKE_TOOL_USE_ID}`,
            ...(callObserved ? { purpose: wakePurpose } : {}),
          },
        ]);
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  it.effect("starts the wake run when Claude opens the wake turn, before its output", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const harness = yield* makeWakeHarness;
        const now = yield* DateTime.now;

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-init-1"),
            text: "Run the build in the background.",
            attachments: [],
          }),
        );
        yield* Queue.offer(harness.sdkMessages, wakeTaskStarted);
        yield* Queue.offer(harness.sdkMessages, turnOneResult);
        yield* harness.awaitTerminal(1);

        yield* harness.offerAndWait(wakeNotification);
        assert.lengthOf(harness.continuationRequests, 0);
        yield* harness.offerAndWait(wakeTurnInit);
        assert.lengthOf(harness.continuationRequests, 1);
        assert.equal(harness.continuationRequests[0]?.detail, WAKE_SUMMARY);

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-init-2"),
            text: "Background task completed.",
            attachments: [],
            providerTurnOrdinal: 2,
            messageCreatedBy: "agent",
            messageCreationSource: "provider",
          }),
        );
        assert.lengthOf(harness.terminalEvents(), 1);

        yield* harness.offerAndWait(wakeAssistant);
        yield* harness.offerAndWait(wakeResult);
        yield* harness.awaitTerminal(2);
        assert.equal(harness.terminalEvents()[1]?.status, "completed");
        assert.lengthOf(harness.continuationRequests, 1);
        assert.isTrue(
          harness.events.some(
            (event) => event.type === "message.updated" && event.message.text === WAKE_RESULT_TEXT,
          ),
        );
        // A woken turn offers no prompt to echo; its response ids are its membership witness.
        const wakeTurn = harness.events.findLast(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.turnTokenUsage !== undefined,
        );
        assert.deepEqual(
          wakeTurn?.type === "provider_turn.updated"
            ? wakeTurn.providerTurn.nativeResponseIds
            : undefined,
          [`msg_${wakeAssistant.uuid}`],
        );
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect(
    "emits one interrupted terminal for a positive task-notification result racing interrupt",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const closeGate = yield* Deferred.make<void>();
          const testScope = yield* Scope.Scope;
          yield* Scope.addFinalizer(testScope, Deferred.succeed(closeGate, undefined));
          const interruptStarted = yield* Deferred.make<void>();
          const harness = yield* makeWakeHarnessWithOptions({
            close: (sdkMessages) =>
              Deferred.await(closeGate).pipe(Effect.andThen(Queue.shutdown(sdkMessages))),
            stopTask: () => Effect.void,
            interrupt: Deferred.succeed(interruptStarted, undefined),
          });
          const idAllocator = yield* IdAllocator.IdAllocatorV2;
          const now = yield* DateTime.now;
          const attemptId = RunAttemptId.make("attempt-claude-interrupt-positive-notif");
          const providerTurnId = idAllocator.derive.providerTurn({
            driver: ClaudeAdapter.CLAUDE_PROVIDER,
            nativeTurnId: `turn:${attemptId}`,
          });

          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId,
              text: "Stop this task.",
              attachments: [],
            }),
          );
          const interrupt = yield* harness.runtime
            .interruptTurn({ providerThread: harness.providerThread, providerTurnId })
            .pipe(Effect.forkChild);
          yield* Deferred.await(interruptStarted);
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "00000000-0000-4000-8000-000000000115",
              result: "Late result after interrupt.",
              numTurns: 7,
              origin: { kind: "task-notification" },
            }),
          );
          expect.soft(harness.terminalEvents(), "close is still held").toEqual([]);
          yield* Deferred.succeed(closeGate, undefined);
          yield* Fiber.join(interrupt);
          const terminal = yield* Queue.take(harness.terminalReceipts);
          assert.equal(terminal.backgroundWork, "ended");
          assert.equal(harness.terminalEvents()[0]?.status, "interrupted");
          assert.lengthOf(harness.terminalEvents(), 1);
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  const makeSubagentAssistantFrames = (input: {
    readonly parentToolUseId: string;
    readonly uuid: string;
    readonly messageId?: string;
    readonly text?: string;
    readonly bashToolUseId?: string;
  }): ReadonlyArray<SDKMessage> =>
    [
      ...(input.text === undefined ? [] : [{ type: "text", text: input.text }]),
      ...(input.bashToolUseId === undefined
        ? []
        : [
            {
              type: "tool_use",
              id: input.bashToolUseId,
              name: "Bash",
              input: { command: "git log -5" },
            },
          ]),
    ].map((block, index) =>
      claudeSdkFrame({
        type: "assistant",
        message: {
          model: "claude-sonnet-4-6",
          id: input.messageId ?? `msg_${input.uuid}`,
          type: "message",
          role: "assistant",
          content: [block],
        },
        parent_tool_use_id: input.parentToolUseId,
        uuid: index === 0 ? input.uuid : `${input.uuid}:${index}`,
        session_id: WAKE_NATIVE_SESSION,
      }),
    );

  const makeSubagentToolResultFrame = (input: {
    readonly parentToolUseId: string;
    readonly uuid: string;
    readonly toolUseId: string;
  }) =>
    claudeSdkFrame({
      type: "user",
      message: {
        role: "user",
        content: [{ type: "tool_result", tool_use_id: input.toolUseId, content: "ok" }],
      },
      parent_tool_use_id: input.parentToolUseId,
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  const makeSubagentTaskStartedFrame = (input: {
    readonly taskId: string;
    readonly toolUseId: string;
    readonly uuid: string;
  }) =>
    claudeSdkFrame({
      type: "system",
      subtype: "task_started",
      task_id: input.taskId,
      tool_use_id: input.toolUseId,
      description: "Audit recent commits",
      subagent_type: "general-purpose",
      is_backgrounded: true,
      task_type: "local_agent",
      prompt: "Audit the last five commits.",
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  const makeSubagentNotificationFrame = (input: {
    readonly taskId: string;
    readonly toolUseId: string;
    readonly summary: string;
    readonly uuid: string;
  }) =>
    claudeSdkFrame({
      type: "system",
      subtype: "task_notification",
      task_id: input.taskId,
      tool_use_id: input.toolUseId,
      status: "completed",
      output_file: `/tmp/${input.taskId}.output`,
      summary: input.summary,
      uuid: input.uuid,
      session_id: WAKE_NATIVE_SESSION,
    });

  it.effect(
    "keeps native background work running after an aborted result until close retry succeeds",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const toolUseId = "toolu-close-retry-agent";
          const bashId = "toolu-close-retry-bash";
          const requested = yield* Deferred.make<void>();
          const acknowledge = yield* Deferred.make<void>();
          const retryCloseRequested = yield* Deferred.make<void>();
          const releaseRetryClose = yield* Deferred.make<void>();
          let interrupts = 0;
          let closes = 0;
          const harness = yield* makeWakeHarnessWithOptions({
            interrupt: Effect.gen(function* () {
              interrupts++;
              yield* Deferred.succeed(requested, undefined);
              yield* Deferred.await(acknowledge);
            }),
            close: (messages) =>
              Effect.gen(function* () {
                closes++;
                // Fault injection at the runner's error-capable close contract.
                if (closes === 1)
                  return yield* new ClaudeAdapter.ClaudeAgentSdkQueryRunnerError({
                    method: "close",
                    cause: "query is still attached",
                  });
                yield* Deferred.succeed(retryCloseRequested, undefined);
                yield* Deferred.await(releaseRetryClose);
                yield* Queue.shutdown(messages);
              }),
          });
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-claude-earlier-close-retry"),
              text: "Start an earlier background audit.",
              attachments: [],
            }),
          );
          yield* Queue.take(harness.runningReceipts);
          yield* harness.offerAndWait(
            makeSubagentTaskStartedFrame({
              taskId: "task-earlier-close-retry",
              toolUseId: "toolu-earlier-close-retry",
              uuid: "earlier-close-retry-started",
            }),
          );
          yield* harness.offerAndWait(
            makeResultFrame({ uuid: "earlier-close-retry-completed", result: "Audit continues." }),
          );
          assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "completed");
          const earlierStatuses = () =>
            harness.events.flatMap((event) =>
              event.type === "subagent.updated" &&
              event.subagent.nativeTaskRef?.nativeId === "task-earlier-close-retry"
                ? [event.subagent.status]
                : [],
            );
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-claude-close-retry"),
              providerTurnOrdinal: 2,
              text: "Audit in the background.",
              attachments: [],
            }),
          );
          const providerTurnId = yield* Queue.take(harness.runningReceipts);
          const interruptTerminals = () =>
            harness.terminalEvents().filter((event) => event.providerTurnId === providerTurnId);
          for (const message of [
            makeSubagentTaskStartedFrame({
              taskId: "task-close-retry",
              toolUseId,
              uuid: "close-retry-agent-started",
            }),
            ...makeSubagentAssistantFrames({
              parentToolUseId: toolUseId,
              uuid: "close-retry-agent-bash",
              bashToolUseId: bashId,
            }),
            wakeTaskStarted,
          ])
            yield* harness.offerAndWait(message);
          const bashStatuses = () =>
            harness.events.flatMap((event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.nativeItemRef?.nativeId === bashId
                ? [`${event.turnItem.type}:${event.turnItem.status}`]
                : [],
            );
          assert.deepEqual(bashStatuses(), ["command_execution:running"]);
          assert.isTrue(yield* harness.hasPendingBackgroundWork);
          const beforeInterrupt = harness.events.length;
          const clearedRosters = () =>
            providerThreadRosterEvents(harness.events.slice(beforeInterrupt)).filter(
              (event) =>
                event.providerThread.status === "idle" &&
                event.providerThread.pendingBackgroundTasks?.length === 0,
            );
          const interrupt = harness.runtime.interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId,
          });
          const first = yield* interrupt.pipe(Effect.flip, Effect.forkChild);
          yield* Deferred.await(requested);
          // The stream handles a native result independently of the held SDK ACK.
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: "close-retry-aborted",
              result: "",
              terminalReason: "aborted_tools",
            }),
          );
          assert.equal(closes, 0);
          yield* Deferred.succeed(acknowledge, undefined);
          const error = yield* Fiber.join(first);
          assert.equal(error._tag, "ProviderAdapterInterruptError");
          assert.equal(closes, 1);
          expect.soft(interruptTerminals(), "failed close cannot end the turn").toEqual([]);
          expect
            .soft(earlierStatuses(), "failed close cannot settle the earlier run")
            .toEqual(["running"]);
          expect
            .soft(bashStatuses(), "failed close cannot settle the native tool")
            .toEqual(["command_execution:running"]);
          expect.soft(clearedRosters(), "failed close cannot clear the roster").toEqual([]);

          const retry = yield* interrupt.pipe(Effect.exit, Effect.forkChild);
          const retryReachedClose = yield* Effect.raceFirst(
            Deferred.await(retryCloseRequested).pipe(Effect.as(true)),
            Fiber.await(retry).pipe(Effect.as(false)),
          );
          expect.soft(retryReachedClose, "retry must re-enter close").toBe(true);
          expect.soft(interruptTerminals(), "retry close is still held").toEqual([]);
          expect
            .soft(earlierStatuses(), "held close cannot settle the earlier run")
            .toEqual(["running"]);
          expect
            .soft(bashStatuses(), "retry close cannot settle the native tool early")
            .toEqual(["command_execution:running"]);
          expect.soft(clearedRosters(), "retry close cannot clear the roster early").toEqual([]);
          yield* Deferred.succeed(releaseRetryClose, undefined);
          const retried = yield* Fiber.join(retry);
          expect
            .soft(retried, "close retry must still reach the active turn")
            .toEqual(Exit.succeed(undefined));
          if (Exit.isSuccess(retried)) yield* Queue.take(harness.terminalReceipts);
          assert.lengthOf(interruptTerminals(), 1);
          assert.equal(interruptTerminals()[0]?.status, "interrupted");
          assert.equal(interruptTerminals()[0]?.backgroundWork, "ended");
          expect.soft(earlierStatuses()).toEqual(["running", "interrupted"]);
          expect.soft(yield* harness.hasPendingBackgroundWork).toBe(false);
          assert.deepEqual(bashStatuses(), [
            "command_execution:running",
            "command_execution:interrupted",
          ]);
          assert.lengthOf(clearedRosters(), 1);
          const interruptedTurn = harness.events.find(
            (event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.id === providerTurnId &&
              event.providerTurn.status === "interrupted",
          );
          assert.equal(
            interruptedTurn?.type === "provider_turn.updated" &&
              interruptedTurn.providerTurn.turnTokenUsage?.usageStatus,
            "partial",
          );
          expect.soft(closes).toBe(2);
          expect.soft(interrupts).toBe(1);
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect("retains an unconfirmed stop after 10 seconds and fences its late result", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const requested = yield* Deferred.make<void>();
        const acknowledge = yield* Deferred.make<void>();
        const closeRequested = yield* Deferred.make<void>();
        const harness = yield* makeWakeHarnessWithOptions({
          freshQueueOnReopen: true,
          interrupt: Deferred.succeed(requested, undefined).pipe(
            Effect.andThen(Deferred.await(acknowledge)),
          ),
          // A successful close request does not promise EOF or OS-process exit.
          close: () => Deferred.succeed(closeRequested, undefined),
        });
        const taskId = "task-close-no-eof-earlier";
        const toolUseId = "toolu-close-no-eof-earlier";
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-earlier-close-no-eof"),
            text: "Audit in the background.",
            attachments: [],
          }),
        );
        yield* Queue.take(harness.runningReceipts);
        yield* harness.offerAndWait(
          makeSubagentTaskStartedFrame({
            taskId,
            toolUseId,
            uuid: "earlier-close-no-eof-started",
          }),
        );
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "earlier-close-no-eof-completed", result: "Audit continues." }),
        );
        assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "completed");
        const taskStatuses = () =>
          harness.events.flatMap((event) =>
            event.type === "subagent.updated" && event.subagent.nativeTaskRef?.nativeId === taskId
              ? [event.subagent.status]
              : [],
          );
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-close-no-eof"),
            providerTurnOrdinal: 2,
            text: "Hold the command.",
            attachments: [],
          }),
        );
        const providerTurnId = yield* Queue.take(harness.runningReceipts);
        const interruptTerminals = () =>
          harness.terminalEvents().filter((event) => event.providerTurnId === providerTurnId);
        const interrupt = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId,
          })
          .pipe(Effect.forkChild);
        yield* Deferred.await(requested);
        yield* harness.offerAndWait(
          makeResultFrame({
            uuid: "close-no-eof-aborted",
            result: "",
            terminalReason: "aborted_tools",
          }),
        );
        yield* Deferred.succeed(acknowledge, undefined);
        yield* Deferred.await(closeRequested);
        expect.soft(interruptTerminals(), "query remains attached until the EOF bound").toEqual([]);
        yield* TestClock.adjust("9999 millis");
        expect.soft(interruptTerminals(), "the EOF bound has not elapsed").toEqual([]);
        expect
          .soft(taskStatuses(), "the earlier agent still belongs to the attached query")
          .toEqual(["running"]);
        yield* TestClock.adjust("1 millis");
        const timeout = yield* Fiber.join(interrupt).pipe(Effect.flip);
        assert.equal(timeout._tag, "ProviderAdapterInterruptTimeoutError");
        assert.lengthOf(interruptTerminals(), 0);
        expect(taskStatuses()).toEqual(["running"]);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "late-old-query-result", result: "Old process output." }),
          undefined,
          harness.processQueues[0]!,
        );
        assert.lengthOf(interruptTerminals(), 0);
        yield* Queue.shutdown(harness.processQueues[0]!);
        yield* Deferred.await(harness.processExits[0]!);
        const terminal = yield* Queue.take(harness.terminalReceipts);
        assert.equal(terminal.status, "interrupted");
        assert.equal(terminal.backgroundWork, "ended");
        assert.lengthOf(interruptTerminals(), 1);
        expect.soft(taskStatuses()).toEqual(["running", "interrupted"]);
        expect.soft(yield* harness.hasPendingBackgroundWork).toBe(false);
        const interruptedTurn = harness.events.find(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.id === providerTurnId &&
            event.providerTurn.status === "interrupted",
        );
        assert.equal(
          interruptedTurn?.type === "provider_turn.updated" &&
            interruptedTurn.providerTurn.turnTokenUsage?.usageStatus,
          "partial",
        );
        assert.deepEqual(
          interruptedTurn?.type === "provider_turn.updated"
            ? interruptedTurn.providerTurn.usageClosure
            : undefined,
          { version: 1, state: "open", reason: "turn_not_completed" },
        );

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-after-close-no-eof"),
            providerTurnOrdinal: 3,
            text: "Change direction.",
            attachments: [],
          }),
        );
        const nextTurnId = yield* Queue.take(harness.runningReceipts);
        assert.notEqual(nextTurnId, providerTurnId);
        assert.lengthOf(harness.processQueues, 2);
        yield* harness.offerAndWait(
          makeSubagentTaskStartedFrame({ taskId, toolUseId, uuid: "new-query-resumes-agent" }),
          undefined,
          harness.processQueues[1]!,
        );

        assert.lengthOf(harness.terminalEvents(), 2);
        assert.isFalse(
          harness.events.some(
            (event) =>
              event.type === "message.updated" && event.message.text === "Old process output.",
          ),
        );
        const nextTurn = harness.events.findLast(
          (event) => event.type === "provider_turn.updated" && event.providerTurn.id === nextTurnId,
        );
        assert.equal(
          nextTurn?.type === "provider_turn.updated" && nextTurn.providerTurn.status,
          "running",
        );
        yield* Queue.shutdown(harness.sdkMessages);
        yield* Deferred.await(harness.processExits[0]!);
        yield* harness.offerAndWait(
          makeSubagentAssistantFrames({
            parentToolUseId: toolUseId,
            uuid: "new-query-agent-text",
            text: "New native work.",
          })[0]!,
          undefined,
          harness.processQueues[1]!,
        );
        assert.equal(
          taskStatuses().at(-1),
          "running",
          "old EOF cannot end a resumed task on the replacement query",
        );
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        yield* harness.offerAndWait(
          makeSubagentNotificationFrame({
            taskId,
            toolUseId,
            uuid: "new-query-agent-completed",
            summary: "Done.",
          }),
          undefined,
          harness.processQueues[1]!,
        );
        yield* harness.offerAndWait(
          makeResultFrame({ uuid: "new-query-result", result: "New process output." }),
          undefined,
          harness.processQueues[1]!,
        );
        const completed = yield* Queue.take(harness.terminalReceipts);
        assert.equal(completed.providerTurnId, nextTurnId);
        assert.equal(completed.status, "completed");
        assert.lengthOf(harness.terminalEvents(), 3);
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect.each(["restart", "Stop"] as const)(
    "defers the aborted-result terminal until query detach for %s",
    (operation) =>
      Effect.scoped(
        Effect.gen(function* () {
          const requested = yield* Deferred.make<void>();
          const acknowledge = yield* Deferred.make<void>();
          let closes = 0;
          const harness = yield* makeWakeHarnessWithOptions({
            interrupt: Deferred.succeed(requested, undefined).pipe(
              Effect.andThen(Deferred.await(acknowledge)),
            ),
            close: (messages) =>
              Effect.gen(function* () {
                closes++;
                yield* Queue.shutdown(messages);
              }),
          });
          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make(`attempt-claude-detach-${operation}`),
              text: "Hold the command.",
              attachments: [],
            }),
          );
          const providerTurnId = yield* Queue.take(harness.runningReceipts);
          const interrupt = yield* harness.runtime
            .interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId,
              ...(operation === "Stop" ? { requestRuntimeRestart: true } : {}),
            })
            .pipe(Effect.forkChild);
          yield* Deferred.await(requested);
          yield* harness.offerAndWait(
            makeResultFrame({
              uuid: `detach-${operation}-aborted`,
              result: "",
              terminalReason: "aborted_tools",
            }),
          );
          assert.equal(closes, 0);
          expect
            .soft(harness.terminalEvents(), "native result is not the SDK ACK or detach")
            .toEqual([]);
          yield* Deferred.succeed(acknowledge, undefined);
          yield* Fiber.join(interrupt);
          const terminal = yield* Queue.take(harness.terminalReceipts);
          assert.equal(terminal.status, "interrupted");
          assert.equal(terminal.backgroundWork, "ended");
          assert.lengthOf(harness.terminalEvents(), 1);
          assert.equal(closes, 1);
          const interruptedTurn = harness.events.find(
            (event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.id === providerTurnId &&
              event.providerTurn.status === "interrupted",
          );
          assert.equal(
            interruptedTurn?.type === "provider_turn.updated" &&
              interruptedTurn.providerTurn.turnTokenUsage?.usageStatus,
            "partial",
          );
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect.each(["EOF", "restart", "Stop", "settled Stop", "settled Stop failed close"] as const)(
    "ends an earlier run's native agent with its own identity when the same query detaches on %s",
    (operation) =>
      Effect.scoped(
        Effect.gen(function* () {
          const taskId = "task-earlier-run-detach";
          const toolUseId = "toolu-earlier-run-detach";
          const bashId = "toolu-earlier-run-detach-bash";
          const closeRequested = yield* Deferred.make<void>();
          let closes = 0;
          const harness = yield* makeWakeHarnessWithOptions({
            close: (messages) =>
              Effect.gen(function* () {
                closes++;
                yield* Deferred.succeed(closeRequested, undefined);
                if (operation === "settled Stop failed close" && closes === 1)
                  return yield* new ClaudeAdapter.ClaudeAgentSdkQueryRunnerError({
                    method: "close",
                    cause: "query remains attached",
                  });
                yield* Queue.shutdown(messages);
              }),
          });
          const firstInput = makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-claude-earlier-run-detach"),
            text: "Audit in the background.",
            attachments: [],
          });
          yield* harness.runtime.startTurn(firstInput);
          const firstTurnId = yield* Queue.take(harness.runningReceipts);
          for (const message of [
            makeSubagentTaskStartedFrame({ taskId, toolUseId, uuid: "earlier-run-started" }),
            ...makeSubagentAssistantFrames({
              parentToolUseId: toolUseId,
              uuid: "earlier-run-bash",
              bashToolUseId: bashId,
            }),
            makeResultFrame({ uuid: "earlier-run-completed", result: "Audit continues." }),
          ])
            yield* harness.offerAndWait(message);
          assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "completed");
          const runningAgent = harness.events.find(
            (event) => event.type === "subagent.updated" && event.subagent.status === "running",
          );
          assert.equal(runningAgent?.type, "subagent.updated");
          if (runningAgent?.type !== "subagent.updated") return;
          const agent = runningAgent.subagent;
          const ownedNodeIds = harness.events.flatMap((event) =>
            event.type === "node.updated" &&
            (event.node.id === agent.id || event.node.threadId === agent.childThreadId)
              ? [event.node.id]
              : [],
          );
          assert.equal(new Set(ownedNodeIds).size, 3);
          assert.isTrue(yield* harness.hasPendingBackgroundWork);

          yield* harness.runtime.startTurn(
            makeClaudeTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-claude-later-run-detach"),
              providerTurnOrdinal: 2,
              text: "Start another run in the same process.",
              attachments: [],
            }),
          );
          const secondTurnId = yield* Queue.take(harness.runningReceipts);
          assert.notEqual(secondTurnId, firstTurnId);
          assert.lengthOf(harness.processQueues, 1);
          if (operation === "EOF") {
            yield* Queue.shutdown(harness.sdkMessages);
            assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "failed");
          } else {
            if (operation.startsWith("settled Stop")) {
              yield* harness.offerAndWait(
                makeResultFrame({ uuid: "later-run-completed", result: "Done." }),
              );
              assert.equal((yield* Queue.take(harness.terminalReceipts)).status, "completed");
            }
            if (operation === "settled Stop failed close") {
              const failedClose = yield* harness.runtime
                .interruptTurn({
                  providerThread: harness.providerThread,
                  providerTurnId: secondTurnId,
                  requestRuntimeRestart: true,
                })
                .pipe(Effect.exit, Effect.forkChild);
              yield* Deferred.await(closeRequested);
              // The existing close wait must never turn a failed close into detachment.
              yield* TestClock.adjust("10 seconds");
              expect
                .soft(
                  Exit.isFailure(yield* Fiber.join(failedClose)),
                  "settled Stop must propagate close failure",
                )
                .toBe(true);
              expect
                .soft(
                  harness.events
                    .filter(
                      (event) =>
                        event.type === "turn_item.updated" &&
                        event.turnItem.nativeItemRef?.nativeId === bashId,
                    )
                    .map((event) => event.type === "turn_item.updated" && event.turnItem.status),
                  "failed close leaves the native tool running",
                )
                .toEqual(["running"]);
              assert.isTrue(yield* harness.hasPendingBackgroundWork);
            }
            yield* harness.runtime.interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId: secondTurnId,
              ...(operation === "restart" ? {} : { requestRuntimeRestart: true }),
            });
          }
          yield* Effect.yieldNow;
          const status = operation === "EOF" ? "failed" : "interrupted";
          const endedAgents = harness.events.filter(
            (event) =>
              event.type === "subagent.updated" &&
              event.subagent.id === agent.id &&
              event.subagent.status === status,
          );
          expect
            .soft(endedAgents, "the old subscriber needs its native agent's end")
            .toHaveLength(1);
          expect
            .soft(yield* harness.hasPendingBackgroundWork, "detached work cannot pin idle")
            .toBe(false);
          for (const nodeId of new Set(ownedNodeIds)) {
            expect
              .soft(
                harness.events.filter(
                  (event) =>
                    event.type === "node.updated" &&
                    event.node.id === nodeId &&
                    event.node.status === status,
                ),
                `native node ${nodeId} ends once`,
              )
              .toHaveLength(1);
          }
          const endedItems = harness.events.filter(
            (event) =>
              event.type === "turn_item.updated" &&
              (event.turnItem.nodeId === agent.id ||
                event.turnItem.nativeItemRef?.nativeId === bashId) &&
              event.turnItem.status === status,
          );
          expect.soft(endedItems).toHaveLength(2);
          for (const event of endedItems) {
            if (event.type !== "turn_item.updated" || event.turnItem.nodeId !== agent.id) continue;
            assert.equal(event.turnItem.runId, firstInput.runId);
            assert.equal(event.turnItem.providerTurnId, firstTurnId);
            assert.equal(event.turnItem.providerThreadId, firstInput.providerThread.id);
          }
          for (const event of endedAgents) {
            if (event.type !== "subagent.updated") continue;
            assert.equal(event.subagent.runId, firstInput.runId);
            assert.equal(event.subagent.threadId, firstInput.threadId);
            assert.equal(event.subagent.parentNodeId, firstInput.rootNodeId);
            assert.equal(event.subagent.childThreadId, agent.childThreadId);
          }
          const firstTurn = harness.events.findLast(
            (event) =>
              event.type === "provider_turn.updated" && event.providerTurn.id === firstTurnId,
          );
          assert.equal(
            firstTurn?.type === "provider_turn.updated" && firstTurn.providerTurn.status,
            "completed",
          );
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect("re-opens a resumed subagent whose task_started races past settle", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const SUBAGENT_TASK_ID = "task-resume-postsettle";
        const SUBAGENT_TOOL_USE_ID = "toolu-resume-postsettle";
        const RESUME_TOOL_USE_ID = "toolu-resume-postsettle-sendmessage";
        const FIRST_SUMMARY = "Answered early.";
        const SECOND_SUMMARY = "RESUME_SETTLE_DONE";
        const subagentTaskStarted = claudeSdkFrame({
          type: "system",
          subtype: "task_started",
          task_id: SUBAGENT_TASK_ID,
          tool_use_id: SUBAGENT_TOOL_USE_ID,
          description: "Sleep then echo done token",
          subagent_type: "general-purpose",
          task_type: "local_agent",
          prompt: "Run the shell command, then return exactly RESUME_SETTLE_DONE.",
          uuid: "00000000-0000-4000-8000-000000000501",
          session_id: WAKE_NATIVE_SESSION,
        });
        const firstNotification = claudeSdkFrame({
          type: "system",
          subtype: "task_notification",
          task_id: SUBAGENT_TASK_ID,
          tool_use_id: SUBAGENT_TOOL_USE_ID,
          status: "completed",
          output_file: "/tmp/task-resume-postsettle.output",
          summary: FIRST_SUMMARY,
          uuid: "00000000-0000-4000-8000-000000000502",
          session_id: WAKE_NATIVE_SESSION,
        });
        const resumeTaskStarted = claudeSdkFrame({
          type: "system",
          subtype: "task_started",
          task_id: SUBAGENT_TASK_ID,
          tool_use_id: RESUME_TOOL_USE_ID,
          description: "Sleep then echo done token",
          is_backgrounded: true,
          task_type: "local_agent",
          uuid: "00000000-0000-4000-8000-000000000505",
          session_id: WAKE_NATIVE_SESSION,
        });
        const secondNotification = claudeSdkFrame({
          type: "system",
          subtype: "task_notification",
          task_id: SUBAGENT_TASK_ID,
          tool_use_id: RESUME_TOOL_USE_ID,
          status: "completed",
          output_file: "/tmp/task-resume-postsettle.output",
          summary: SECOND_SUMMARY,
          uuid: "00000000-0000-4000-8000-000000000506",
          session_id: WAKE_NATIVE_SESSION,
        });

        const harness = yield* makeWakeHarness;
        const now = yield* DateTime.now;
        const subagentEvents = () =>
          harness.events.filter(
            (
              event,
            ): event is Extract<
              ProviderAdapter.ProviderAdapterEvent,
              { type: "subagent.updated" }
            > => event.type === "subagent.updated",
          );

        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-9a"),
            text: "Spawn a background subagent and stop.",
            attachments: [],
          }),
        );
        yield* Queue.offer(harness.sdkMessages, subagentTaskStarted);
        yield* harness.until(() => subagentEvents().length >= 1);
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000503",
            result: "Spawned the subagent in the background.",
          }),
        );
        yield* harness.awaitTerminal(1);

        yield* Queue.offer(harness.sdkMessages, firstNotification);
        yield* harness.awaitContinuation(1);
        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000504",
            result: "The subagent answered early.",
          }),
        );
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-9b"),
            text: "Background task completed.",
            attachments: [],
            providerTurnOrdinal: 2,
            messageCreatedBy: "agent",
            messageCreationSource: "provider",
          }),
        );
        yield* harness.awaitTerminal(2);
        assert.equal(subagentEvents().at(-1)?.subagent.status, "completed");
        assert.equal(subagentEvents().at(-1)?.subagent.result, FIRST_SUMMARY);
        assert.isFalse(yield* harness.hasPendingBackgroundWork);

        yield* Queue.offer(
          harness.sdkMessages,
          claudeSdkFrame({
            type: "assistant",
            message: {
              model: "claude-sonnet-4-6",
              id: "msg_resume_postsettle_sendmessage",
              type: "message",
              role: "assistant",
              content: [
                {
                  type: "tool_use",
                  id: RESUME_TOOL_USE_ID,
                  name: "SendMessage",
                  input: {
                    to: SUBAGENT_TASK_ID,
                    summary: "Resume the subagent",
                    message: "Continue and return the token.",
                  },
                },
              ],
            },
            parent_tool_use_id: null,
            uuid: "00000000-0000-4000-8000-000000000508",
            session_id: WAKE_NATIVE_SESSION,
          }),
        );
        yield* Queue.offer(harness.sdkMessages, resumeTaskStarted);
        const resumeAck = {
          success: true,
          message: `Resuming agent ${SUBAGENT_TASK_ID.slice(0, 7)}`,
          resumedAgentId: SUBAGENT_TASK_ID,
          pin: { id: SUBAGENT_TASK_ID, name: SUBAGENT_TASK_ID, ref: "42ab31" },
        };
        yield* Queue.offer(
          harness.sdkMessages,
          claudeSdkFrame({
            type: "user",
            message: {
              role: "user",
              content: [
                {
                  tool_use_id: RESUME_TOOL_USE_ID,
                  type: "tool_result",
                  content: [
                    {
                      type: "text",
                      text: encodeJsonString(resumeAck),
                    },
                  ],
                },
              ],
            },
            parent_tool_use_id: null,
            uuid: "00000000-0000-4000-8000-000000000509",
            session_id: WAKE_NATIVE_SESSION,
            tool_use_result: resumeAck,
          }),
        );
        for (const frame of [
          ...makeSubagentAssistantFrames({
            parentToolUseId: SUBAGENT_TOOL_USE_ID,
            uuid: "00000000-0000-4000-8000-000000000961",
            text: "RESUMED_WORK",
            bashToolUseId: "toolu-resume-postsettle-bash",
          }),
          makeSubagentToolResultFrame({
            parentToolUseId: SUBAGENT_TOOL_USE_ID,
            uuid: "00000000-0000-4000-8000-000000000962",
            toolUseId: "toolu-resume-postsettle-bash",
          }),
        ]) {
          yield* Queue.offer(harness.sdkMessages, frame);
        }
        yield* Queue.offer(harness.sdkMessages, secondNotification);
        yield* harness.awaitContinuation(2);
        assert.equal(harness.continuationRequests[1]?.detail, SECOND_SUMMARY);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);

        yield* Queue.offer(
          harness.sdkMessages,
          makeResultFrame({
            uuid: "00000000-0000-4000-8000-000000000507",
            result: "The subagent finished with RESUME_SETTLE_DONE.",
          }),
        );
        yield* harness.runtime.startTurn(
          makeClaudeTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-claude-wake-9c"),
            text: "Background task completed.",
            attachments: [],
            providerTurnOrdinal: 3,
            messageCreatedBy: "agent",
            messageCreationSource: "provider",
          }),
        );
        yield* harness.awaitTerminal(3);

        const statuses = subagentEvents().map((event) => event.subagent.status);
        const firstCompleted = statuses.indexOf("completed");
        const reopenedIndex = statuses.lastIndexOf("running");
        assert.isAbove(reopenedIndex, firstCompleted);
        assert.isNull(subagentEvents()[reopenedIndex]?.subagent.result);
        assert.equal(subagentEvents()[reopenedIndex]?.subagent.runId, "run-attempt-claude-wake-9c");
        assert.equal(
          subagentEvents()[reopenedIndex]?.subagent.parentNodeId,
          "node-attempt-claude-wake-9c",
        );
        // The execution node re-opens too, even though the registry entry was
        // already pre-opened by the wake buffer before the drain replay.
        const subagentNodes = harness.events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "node.updated" }> =>
            event.type === "node.updated" &&
            event.node.kind === "subagent" &&
            event.node.nativeItemRef?.nativeId === SUBAGENT_TASK_ID,
        );
        const nodeStatuses = subagentNodes.map((event) => event.node.status);
        assert.isAbove(nodeStatuses.lastIndexOf("running"), nodeStatuses.indexOf("completed"));
        const finalSubagent = subagentEvents().at(-1)?.subagent;
        assert.equal(finalSubagent?.status, "completed");
        assert.equal(finalSubagent?.result, SECOND_SUMMARY);
        assert.equal(finalSubagent?.runId, "run-attempt-claude-wake-9c");
        assert.equal(finalSubagent?.parentNodeId, "node-attempt-claude-wake-9c");
        const finalNode = subagentNodes.at(-1)?.node;
        assert.equal(finalNode?.rootNodeId, "node-attempt-claude-wake-9c");
        assert.equal(finalNode?.parentNodeId, "node-attempt-claude-wake-9c");
        assert.equal(finalNode?.providerTurnId, harness.terminalEvents().at(-1)?.providerTurnId);
        // Its work is projected once, by the drain that re-opens it.
        const reopenIndex = harness.events.findIndex(
          (event) =>
            event.type === "subagent.updated" &&
            event.subagent.status === "running" &&
            event.subagent.runId === "run-attempt-claude-wake-9c",
        );
        assert.isAtLeast(reopenIndex, 0);
        const resumedWorkIndexes = harness.events.flatMap((event, index) =>
          event.type === "message.updated" && event.message.text === "RESUMED_WORK" ? [index] : [],
        );
        assert.lengthOf(resumedWorkIndexes, 1);
        assert.isAbove(resumedWorkIndexes[0] ?? -1, reopenIndex);
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );
});
