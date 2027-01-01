import { PROMPT_SUGGESTION_INSTRUCTION } from "@t3tools/provider-core/server/promptSuggestion";
import * as CapacityRecovery from "../../prism/RecoveryCoordinator.ts";

import * as CapacityHistory from "../../prism/RecoveryHistory.ts";

import {
  recoveryRun as capacityRun,
  threadFor as capacityThread,
  errorFor as capacityErrorItem,
} from "../../prism/recovery.testkit.ts";

import { retryCommand as capacityRetryCommand } from "../../prism/recoveryPolicy.ts";

import * as CapacitySqlite from "../../persistence/Sqlite.ts";

import * as CapacitySettings from "../../serverSettings.ts";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";

import * as NodeServices from "@effect/platform-node/NodeServices";

import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { CodexSettings } from "@t3tools/contracts/settings";

import { assert, describe, it } from "@effect/vitest";

import * as CodexClient from "effect-codex-app-server/client";

import type * as CodexError from "effect-codex-app-server/errors";
import * as CodexReplay from "effect-codex-app-server/replay";

import type * as CodexSchema from "effect-codex-app-server/schema";

import * as DateTime from "effect/DateTime";

import * as Deferred from "effect/Deferred";

import * as Digest from "effect/crypto/Digest";

import * as Cause from "effect/Cause";

import * as Effect from "effect/Effect";

import * as Predicate from "effect/Predicate";

import * as FileSystem from "effect/FileSystem";

import * as Fiber from "effect/Fiber";

import * as Layer from "effect/Layer";

import * as PubSub from "effect/PubSub";

import * as Queue from "effect/Queue";

import * as Ref from "effect/Ref";

import * as Schema from "effect/Schema";

import * as Stream from "effect/Stream";

import * as Sink from "effect/Sink";

import * as Stdio from "effect/Stdio";

import * as TestClock from "effect/testing/TestClock";

import { readProviderReplayTranscript } from "@t3tools/provider-testing/replayTranscript";

import packageJson from "../../../package.json" with { type: "json" };

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";

import * as EffectWorker from "../EffectWorker.ts";

import * as Orchestrator from "../Orchestrator.ts";

import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";

import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";

import * as PortScanner from "../../preview/PortScanner.ts";

import * as CodexAdapterSupport from "./CodexAdapterSupport.ts";
import * as CodexAdapter from "./CodexAdapter.ts";

import * as CodexAdapterTestkit from "./CodexAdapter.testkit.ts";

// Upstream keeps this testkit helper private; the fork cases still drive child metadata reads.
function withCodexReplayChildMetadata(
  client: CodexClient.CodexAppServerClient["Service"],
  transcript: CodexReplay.CodexAppServerReplayTranscript,
  readMetadata: (
    threadId: string,
    method: "thread/read" | "thread/resume",
  ) => Effect.Effect<unknown, CodexError.CodexAppServerError> = (threadId) =>
    Effect.succeed({ thread: { id: threadId }, model: null }),
): CodexClient.CodexAppServerClient["Service"] {
  const childThreadIds = new Set(
    transcript.entries.flatMap((entry) => {
      if (entry.type !== "emit_inbound" || !Predicate.isObject(entry.frame)) return [];
      const params = entry.frame.params;
      if (!Predicate.isObject(params) || !Predicate.isObject(params.item)) return [];
      const item = params.item;
      if (item.type === "subAgentActivity" && typeof item.agentThreadId === "string") {
        return [item.agentThreadId];
      }
      return item.type === "collabAgentToolCall" && Array.isArray(item.receiverThreadIds)
        ? item.receiverThreadIds.filter(Predicate.isString)
        : [];
    }),
  );
  return {
    ...client,
    raw: {
      ...client.raw,
      request: (method, params) =>
        (method === "thread/read" || method === "thread/resume") &&
        Predicate.isObject(params) &&
        (method === "thread/read" ? params.includeTurns === false : params.excludeTurns === true) &&
        typeof params.threadId === "string" &&
        childThreadIds.has(params.threadId)
          ? readMetadata(params.threadId, method)
          : client.raw.request(method, params),
    },
  };
}

const layerAdapterTest = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  CapacitySettings.layerTest(),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const decodeNativeJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));

const replayTranscriptJson = Schema.fromJsonString(CodexReplay.CodexAppServerReplayTranscript);

const encodeReplayTranscriptJson = Schema.encodeEffect(replayTranscriptJson);

const decodeReplayTranscriptJson = Schema.decodeUnknownEffect(replayTranscriptJson);

const encodeStringJson = Schema.encodeEffect(Schema.fromJsonString(Schema.String));

const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

describe("CodexAdapter runtime policy", () => {
  it.effect("routes subscription-sharing subagents through T3 delegation", () =>
    Effect.gen(function* () {
      const build = (subscriptionSharing: boolean) =>
        CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId: "native-delegation",
          codexInput: [{ type: "text", text: "Ask a subagent to review this change." }],
          runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: null },
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          hasT3Mcp: true,
          subscriptionSharing,
        });

      // Fork guidance routes every subagent through `delegate_task`, shared subscription or not.
      for (const subscriptionSharing of [true, false]) {
        const instructions = Object.values(
          (yield* build(subscriptionSharing)).additionalContext ?? {},
        )
          .map((entry) => entry.value)
          .join("\n");
        assert.include(instructions, "Use `delegate_task`");
        assert.notInclude(instructions, "spawn_agent");
      }
    }),
  );

  it.each([
    [[{ type: "mcp", server: "t3-code" }], ["t3-code", "t3-code-direct"], "observed_clean"],
    [[{ type: "mcp", server: "t3-code", tool: "web_read" }], ["t3-code-direct"], "observed_clean"],
    [[], ["t3-code", "t3-code-direct"], "observed_unexpected"],
    [[{ type: "mcp", server: "t3-code" }], ["t3-code", "user-server"], "observed_unexpected"],
  ] as const)("judges bare MCP inventory %j against %j as %s", (additions, servers, status) => {
    const evidence = CodexAdapter.codexBareMcpEvidence(
      { additions, nativeHomeOwnerThreadId: ThreadId.make("bare-owner") },
      servers,
      "native-bare",
    );
    assert.equal(evidence.status, status);
  });
});
const DEFAULT_CODEX_SETTINGS = Schema.decodeSync(CodexSettings)({});

const CHATGPT_SHARING_LIMIT_MESSAGE =
  "stream disconnected before completion: The ChatGPT user has reached their Subscription Sharing usage limit. Ask the user to try again after their usage limit resets or use an API key instead.";

const decodeCodexSettings = Schema.decodeEffect(CodexSettings);

const CODEX_TEST_MODEL_SELECTION = {
  instanceId: CodexAdapterSupport.CODEX_DEFAULT_INSTANCE_ID,
  model: "gpt-5.4",
} satisfies ModelSelection;

const CODEX_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});

const CODEX_TEST_THREAD_TITLE = "Codex continuation test";

function makeCodexTestAppThread(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
}): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make(`project-${input.threadId}`),
    title: CODEX_TEST_THREAD_TITLE,
    providerInstanceId: CodexAdapterSupport.CODEX_DEFAULT_INSTANCE_ID,
    modelSelection: CODEX_TEST_MODEL_SELECTION,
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

function makeCodexTestTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
}): ProviderAdapter.ProviderAdapterTurnInput {
  return {
    appThread: makeCodexTestAppThread(input),
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: 1,
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: [],
    },
    modelSelection: CODEX_TEST_MODEL_SELECTION,
    runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
  };
}

function makeCodexReplayTurn(input: {
  readonly id: string;
  readonly status: "inProgress" | "completed" | "interrupted" | "failed";
}): Record<string, unknown> {
  const terminal =
    input.status === "completed" || input.status === "interrupted" || input.status === "failed";
  return {
    id: input.id,
    items: [],
    itemsView: "notLoaded",
    status: input.status,
    error: null,
    startedAt: 1782622440,
    completedAt: terminal ? 1782622450 : null,
    durationMs: null,
  };
}

function codexUsageFrame(input: {
  readonly nativeThreadId: string;
  readonly turnId: string;
  readonly total: number;
  readonly last: number;
}): CodexReplay.CodexAppServerReplayEntry {
  const breakdown = (inputTokens: number) => ({
    totalTokens: inputTokens + 1,
    inputTokens,
    cachedInputTokens: 0,
    outputTokens: 1,
    reasoningOutputTokens: 0,
  });
  return {
    type: "emit_inbound",
    label: `usage ${input.turnId} ${input.total}`,
    frame: {
      method: "thread/tokenUsage/updated",
      params: {
        threadId: input.nativeThreadId,
        turnId: input.turnId,
        tokenUsage: {
          total: breakdown(input.total),
          last: breakdown(input.last),
          modelContextWindow: 200_000,
        },
      },
    },
  };
}

function codexReplayPreamble(input: {
  readonly backgroundCompaction?: boolean;
  readonly nativeThreadId: string;
  readonly nativeTurnId: string;
  readonly prompt: string;
  readonly sentPrompt?: string;
  readonly attachments?: CodexSchema.V2TurnStartParams["input"];
  readonly effort?: string;
  readonly interactionMode?: "plan" | "default";
  readonly turnPolicy?: Pick<
    typeof CodexClient.V2TurnStartParams.Type,
    "approvalPolicy" | "sandboxPolicy"
  >;
}): Array<CodexReplay.CodexAppServerReplayEntry> {
  return [
    {
      type: "expect_outbound",
      label: "initialize",
      frame: {
        id: 1,
        method: "initialize",
        params: {
          clientInfo: { name: "T3 Code", title: "T3 Code", version: packageJson.version },
          capabilities: {
            experimentalApi: true,
            optOutNotificationMethods: ["turn/diff/updated"],
            extensions: {
              "io.modelcontextprotocol/ui": { mimeTypes: ["text/html;profile=mcp-app"] },
            },
          },
        },
      },
    },
    {
      type: "emit_inbound",
      label: "initialize",
      frame: {
        id: 1,
        result: {
          userAgent: "T3 Code/0.156.1",
          codexHome: "/tmp/codex-home",
          platformFamily: "unix",
          platformOs: "macos",
        },
      },
    },
    { type: "expect_outbound", label: "initialized", frame: { method: "initialized" } },
    {
      type: "expect_outbound",
      label: "thread/start",
      frame: {
        id: 2,
        method: "thread/start",
        params: {
          config: input.backgroundCompaction
            ? {
                ...CodexAdapter.CODEX_THREAD_CONFIG,
                "features.async_compaction": true,
                suppress_unstable_features_warning: true,
              }
            : CodexAdapter.CODEX_THREAD_CONFIG,
        },
      },
    },
    {
      type: "emit_inbound",
      label: "thread/start",
      frame: {
        id: 2,
        result: {
          thread: {
            id: input.nativeThreadId,
            sessionId: input.nativeThreadId,
            projectId: null,
            forkedFromId: null,
            preview: "",
            ephemeral: false,
            modelProvider: "openai",
            createdAt: 1782622440,
            updatedAt: 1782622440,
            status: { type: "idle" },
            path: `/tmp/${input.nativeThreadId}.jsonl`,
            cwd: "/workspace",
            cliVersion: "0.144.0",
            source: "vscode",
            threadSource: null,
            agentNickname: null,
            agentRole: null,
            gitInfo: null,
            name: null,
            turns: [],
          },
          model: "gpt-5.4",
          modelProvider: "openai",
          serviceTier: null,
          cwd: "/workspace",
          instructionSources: [],
          approvalPolicy: "on-request",
          approvalsReviewer: "user",
          sandbox: { type: "workspaceWrite", writableRoots: [], networkAccess: false },
          reasoningEffort: "medium",
        },
      },
    },
    {
      type: "expect_outbound",
      label: "turn/start",
      frame: {
        id: 3,
        method: "turn/start",
        params: {
          threadId: input.nativeThreadId,
          input: [
            { type: "text", text: input.sentPrompt ?? input.prompt },
            ...(input.attachments ?? []),
          ],
          cwd: "/workspace",
          model: "gpt-5.4",
          approvalPolicy: "never",
          approvalsReviewer: "user",
          sandboxPolicy: { type: "dangerFullAccess" },
          ...input.turnPolicy,
          summary: "auto",
          ...(input.effort === undefined ? {} : { effort: input.effort }),
          collaborationMode: {
            mode: input.interactionMode ?? "default",
            settings: {
              model: "gpt-5.4",
              ...(input.effort === undefined ? {} : { reasoning_effort: input.effort }),
            },
          },
        },
      },
    },
    {
      type: "emit_inbound",
      label: "turn/start",
      frame: {
        id: 3,
        result: { turn: makeCodexReplayTurn({ id: input.nativeTurnId, status: "inProgress" }) },
      },
    },
    {
      type: "emit_inbound",
      label: "turn/started",
      frame: {
        method: "turn/started",
        params: {
          threadId: input.nativeThreadId,
          turn: makeCodexReplayTurn({ id: input.nativeTurnId, status: "inProgress" }),
        },
      },
    },
  ];
}

/**
 * Every turn/start follows a config/read, and a thread's first turn on a connection names it
 * unless the transcript names it itself. A thread start, resume or fork follows a config/read
 * unless it retries a failed request or the transcript reads config itself. Inserts those
 * exchanges and shifts later client ids.
 */
function withConfigReadBeforeTurnStart(
  entries: ReadonlyArray<CodexReplay.CodexAppServerReplayEntry>,
  threadName = CODEX_TEST_THREAD_TITLE,
): Array<CodexReplay.CodexAppServerReplayEntry> {
  const result: Array<CodexReplay.CodexAppServerReplayEntry> = [];
  let offset = 0;
  let clientIds = new Map<number, number>();
  let namedThreads = new Set<unknown>();
  let transcriptReads = 0;
  let previousOutbound: { readonly method: string; readonly id: number } | undefined;
  let failedMethod: string | undefined;
  for (const entry of entries) {
    const frame = entry.type === "runtime_exit" ? undefined : entry.frame;
    if (!Predicate.isObject(frame) || typeof frame.id !== "number") {
      result.push(entry);
      continue;
    }
    if (entry.type === "expect_outbound" && typeof frame.method === "string") {
      const params = Predicate.isObject(frame.params) ? frame.params : {};
      if (frame.method === "initialize") {
        offset = 0;
        clientIds = new Map();
        namedThreads = new Set();
      }
      if (frame.method === "thread/name/set") namedThreads.add(params.threadId);
      const exchanges: Array<readonly [string, unknown, unknown]> = [];
      const isThreadRequest =
        frame.method === "thread/start" ||
        frame.method === "thread/resume" ||
        frame.method === "thread/fork";
      if (frame.method === "config/read") transcriptReads += 1;
      else if (isThreadRequest && transcriptReads > 0) transcriptReads -= 1;
      else if (
        isThreadRequest &&
        failedMethod !== frame.method &&
        previousOutbound?.method !== "thread/unarchive"
      ) {
        exchanges.push([
          "config/read",
          { ...(params.cwd === undefined ? {} : { cwd: params.cwd }), includeLayers: false },
          { config: {}, origins: {} },
        ]);
      }
      if (frame.method === "turn/start") {
        if (!namedThreads.has(params.threadId)) {
          namedThreads.add(params.threadId);
          exchanges.push(["thread/name/set", { threadId: params.threadId, name: threadName }, {}]);
        }
        exchanges.push([
          "config/read",
          { cwd: params.cwd, includeLayers: false },
          { config: {}, origins: {} },
        ]);
      }
      for (const [method, requestParams, response] of exchanges) {
        const id = frame.id + offset;
        result.push(
          {
            type: "expect_outbound",
            label: method,
            frame: { id, method, params: requestParams },
          },
          { type: "emit_inbound", label: method, frame: { id, result: response } },
        );
        offset += 1;
      }
      previousOutbound = { method: frame.method, id: frame.id };
      failedMethod = undefined;
      clientIds.set(frame.id, frame.id + offset);
      result.push(withReplayRequestId(entry, frame.id + offset));
      continue;
    }
    if (entry.type === "emit_inbound" && frame.id === previousOutbound?.id && "error" in frame) {
      failedMethod = previousOutbound.method;
    }
    const mapped = clientIds.get(frame.id);
    result.push(
      entry.type === "emit_inbound" && frame.method === undefined && mapped !== undefined
        ? withReplayRequestId(entry, mapped)
        : entry,
    );
  }
  return result;
}

function withConfigReads(
  transcript: CodexReplay.CodexAppServerReplayTranscript,
  threadName?: string,
): CodexReplay.CodexAppServerReplayTranscript {
  return { ...transcript, entries: withConfigReadBeforeTurnStart(transcript.entries, threadName) };
}

function makeCodexReplayTranscript(input: {
  readonly scenario: string;
  readonly entries: ReadonlyArray<CodexReplay.CodexAppServerReplayEntry>;
}): CodexReplay.CodexAppServerReplayTranscript {
  return {
    provider: "codex",
    protocol: "codex.app-server",
    version: "0.144.0",
    scenario: input.scenario,
    entries: input.entries,
  };
}

function withReplayRequestId(
  entry: CodexReplay.CodexAppServerReplayEntry,
  id: number,
): CodexReplay.CodexAppServerReplayEntry {
  return entry.type !== "runtime_exit" && Predicate.isObject(entry.frame)
    ? { ...entry, frame: { ...entry.frame, id } }
    : entry;
}

describe("CodexAdapter post-settle continuation", () => {
  // The harness notifies after every recorded event or continuation, so a wait
  // re-checks exactly when the state it reads changes. Subscribing before the
  // first check means a change that lands in between is not lost.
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

  const makeCodexReplayHarness = (
    transcript: CodexReplay.CodexAppServerReplayTranscript,
    onEvent: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<unknown> = () =>
      Effect.void,
    onRequest: (method: string, params: unknown) => Effect.Effect<void> = () => Effect.void,
    readChildMetadata?: Parameters<typeof withCodexReplayChildMetadata>[2],
    beforeEmitInbound?: CodexReplay.CodexAppServerReplayDriver["beforeEmitInbound"],
    onUsageLimits?: CodexAdapter.CodexAdapterOptions["onUsageLimits"],
    promptSuggestions: Effect.Effect<boolean> = Effect.succeed(false),
    onNotification: (method: string) => Effect.Effect<void> = () => Effect.void,
    models?: CodexAdapter.CodexAdapterOptions["models"],
    backgroundCompaction: Effect.Effect<boolean> = Effect.succeed(false),
    attachmentsDir?: string,
  ) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const serverConfig = yield* ProviderReplayHarness.makeReplayServerConfig(
        transcript.scenario,
      ).pipe(Effect.orDie);
      const changes = yield* makeChangeSignal;
      const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
        [];
      const commandStopWatchers: Array<PortScanner.AgentCommandStopWatcher> = [];
      const driver = yield* CodexReplay.makeReplayDriver(
        withConfigReads(transcript),
        beforeEmitInbound === undefined ? {} : { beforeEmitInbound },
      );
      const clientFactory: CodexAdapterSupport.CodexAppServerClientFactoryShape = {
        open: (openInput) =>
          Layer.build(CodexReplay.layerReplayWithDriver(driver)).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterOpenSessionError({
                  driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
                  providerSessionId: openInput.providerSessionId,
                  cause,
                }),
            ),
            Effect.flatMap((context) =>
              Effect.service(CodexClient.CodexAppServerClient).pipe(
                Effect.map((client) =>
                  withCodexReplayChildMetadata(client, transcript, readChildMetadata),
                ),
                Effect.map(
                  (client) =>
                    ({
                      ...client,
                      request: (method, params) =>
                        onRequest(method, params).pipe(
                          Effect.andThen(client.request(method, params)),
                        ),
                      handleServerNotification: (method, handler) =>
                        client.handleServerNotification(method, (payload) =>
                          onNotification(method).pipe(Effect.andThen(handler(payload))),
                        ),
                      raw: {
                        ...client.raw,
                        request: (method, params) =>
                          onRequest(method, params).pipe(
                            Effect.andThen(client.raw.request(method, params)),
                          ),
                      },
                    }) satisfies CodexClient.CodexAppServerClient["Service"],
                ),
                Effect.provide(context),
              ),
            ),
          ),
      };
      const adapter = yield* CodexAdapter.makeCodexAdapter({
        instanceId: CodexAdapterSupport.CODEX_DEFAULT_INSTANCE_ID,
        // These cases never sample a prompt suggestion.
        sampleUsage: { record: () => Effect.void },
        settings: DEFAULT_CODEX_SETTINGS,
        environment: {},
        clientFactory,
        ...(onUsageLimits ? { onUsageLimits } : {}),
        ...(models ? { models } : {}),
        digest: yield* Digest.Digest,
        fileSystem,
        idAllocator,
        serverConfig: attachmentsDir ? { ...serverConfig, attachmentsDir } : serverConfig,
        continuationRequests: {
          offer: (request) =>
            Effect.sync(() => {
              continuationRequests.push(request);
            }).pipe(Effect.andThen(changes.notify)),
        },
        watchCommandStops: (watcher) =>
          Effect.sync(() => {
            commandStopWatchers.push(watcher);
          }),
      });
      const threadId = ThreadId.make(`thread-${transcript.scenario}`);
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make(`provider-session-${transcript.scenario}`),
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
        promptSuggestions,
        backgroundCompaction,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: CODEX_TEST_MODEL_SELECTION,
        runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
      });
      const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
      const firstTerminal = yield* Deferred.make<void>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) =>
          Effect.sync(() => {
            events.push(event);
            // As ProviderSessionManager does once it has published the item.
            if (event.type === "turn_item.updated") runtime.onTurnItemDelivered?.(event.turnItem);
          }).pipe(
            Effect.andThen(
              event.type === "turn.terminal"
                ? Deferred.succeed(firstTerminal, undefined)
                : Effect.void,
            ),
            Effect.andThen(changes.notify),
            Effect.andThen(onEvent(event)),
          ),
        ),
        Effect.forkScoped,
      );
      if (runtime.hasPendingBackgroundWork === undefined) {
        return yield* Effect.die("Codex adapter runtime must expose hasPendingBackgroundWork.");
      }
      const hasPendingBackgroundWork = runtime.hasPendingBackgroundWork;
      const terminalEvents = () =>
        events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }> =>
            event.type === "turn.terminal",
        );
      const subagentUpdates = () =>
        events.filter(
          (
            event,
          ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "subagent.updated" }> =>
            event.type === "subagent.updated",
        );
      return {
        runtime,
        providerThread,
        threadId,
        serverConfig,
        events,
        continuationRequests,
        commandStopWatchers,
        terminalEvents,
        subagentUpdates,
        hasPendingBackgroundWork,
        firstTerminal: Deferred.await(firstTerminal),
        until: changes.until,
        awaitTerminal: (count: number) => changes.until(() => terminalEvents().length >= count),
      };
    });

  it.effect("samples a next-prompt suggestion after a completed root turn", () =>
    Effect.gen(function* () {
      const nativeThreadId = "suggest-thread";
      const nativeTurnId = "suggest-turn";
      const prompt = "Add a subtract function.";
      const transcript = makeCodexReplayTranscript({
        scenario: "prompt-suggestion",
        entries: [
          ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt }),
          codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
          {
            type: "emit_inbound",
            label: "turn/completed",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
              },
            },
          },
          {
            type: "expect_outbound",
            label: "thread/sample",
            frame: {
              id: 4,
              method: "thread/sample",
              params: {
                threadId: nativeThreadId,
                expectedTurnId: nativeTurnId,
                turnTrigger: "automation",
                prompt: PROMPT_SUGGESTION_INSTRUCTION,
                effort: "low",
              },
            },
          },
          {
            type: "emit_inbound",
            label: "thread/sample",
            frame: {
              id: 4,
              result: {
                sourceTurnId: nativeTurnId,
                responseId: "resp-suggest",
                text: "  add tests for subtract\n",
                inputTokens: 11448,
                cachedInputTokens: 11264,
                outputTokens: 16,
              },
            },
          },
        ],
      });
      const harness = yield* makeCodexReplayHarness(
        transcript,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        Effect.succeed(true),
      );
      const turnInput = makeCodexTestTurnInput({
        threadId: harness.threadId,
        providerThread: harness.providerThread,
        now: yield* DateTime.now,
        attemptId: RunAttemptId.make("suggest-attempt"),
        text: prompt,
      });
      yield* harness.runtime.startTurn(turnInput);
      yield* harness.until(() =>
        harness.events.some((event) => event.type === "prompt_suggestion.updated"),
      );
      // The sample is its own billed response, after this turn's counter was final.
      const sampledTurn = harness.events.find(
        (event) =>
          event.type === "provider_turn.updated" && event.providerTurn.status === "completed",
      );
      assert.deepEqual(
        sampledTurn?.type === "provider_turn.updated"
          ? sampledTurn.providerTurn.usageClosure
          : undefined,
        { version: 1, state: "open", reason: "prompt_suggestion_sampled" },
      );
      assert.deepEqual(
        harness.events.filter((event) => event.type === "prompt_suggestion.updated"),
        [
          {
            type: "prompt_suggestion.updated",
            driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
            threadId: harness.threadId,
            runId: turnInput.runId,
            text: "add tests for subtract",
          },
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  const assistantMessages = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
    events.filter(
      (
        event,
      ): event is Extract<ProviderAdapter.ProviderAdapterEvent, { type: "message.updated" }> =>
        event.type === "message.updated" && event.message.role === "assistant",
    );

  it.effect.each([
    {
      name: "counts the turn's context compactions in a closed turn",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        ...(["item/started", "item/completed"] as const).map((method) => ({
          type: "emit_inbound" as const,
          label: method,
          frame: {
            method,
            params: {
              threadId: nativeThreadId,
              turnId: nativeTurnId,
              item: { type: "contextCompaction", id: "closure-compaction" },
            },
          },
        })),
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
      ],
      closure: {
        version: 1,
        state: "main_agent_only",
        witness: "event_stream",
        uncountedCompactions: 1,
      } as const,
    },
    {
      name: "leaves a turn open when the thread total goes backwards mid-turn",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 100, last: 100 }),
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 40, last: 40 }),
      ],
      closure: { version: 1, state: "open", reason: "usage_stream_broken" } as const,
    },
    {
      name: "leaves a turn open when the thread's usage grows under another turn",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
        codexUsageFrame({ nativeThreadId, turnId: "unrelated-turn", total: 30, last: 20 }),
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 35, last: 5 }),
      ],
      closure: { version: 1, state: "open", reason: "usage_unattributed" } as const,
    },
    {
      name: "leaves a turn open when it starts a child thread",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        {
          type: "emit_inbound" as const,
          label: "child started",
          frame: {
            method: "item/completed",
            params: {
              item: {
                type: "subAgentActivity",
                id: "closure-child-call",
                kind: "started",
                agentThreadId: "closure-child-thread",
                agentPath: "/root/explore",
              },
              threadId: nativeThreadId,
              turnId: nativeTurnId,
              completedAtMs: 1782622441000,
            },
          },
        },
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
      ],
      closure: { version: 1, state: "open", reason: "native_child_observed" } as const,
    },
    {
      name: "leaves a turn open when Codex reconnects to retry a response",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
        {
          type: "emit_inbound" as const,
          label: "error/retry",
          frame: {
            method: "error",
            params: {
              threadId: nativeThreadId,
              turnId: nativeTurnId,
              willRetry: true,
              error: {
                message: "Reconnecting... 1/5",
                additionalDetails: "The response stream disconnected.",
                codexErrorInfo: { responseStreamDisconnected: { httpStatusCode: 529 } },
              },
            },
          },
        },
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 25, last: 15 }),
      ],
      closure: { version: 1, state: "open", reason: "usage_stream_broken" } as const,
    },
    {
      name: "leaves a turn open when it sends input to an existing child thread",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        {
          type: "emit_inbound" as const,
          label: "send input",
          frame: {
            method: "item/completed",
            params: {
              threadId: nativeThreadId,
              turnId: nativeTurnId,
              item: {
                type: "collabAgentToolCall",
                id: "closure-send-input",
                tool: "sendInput",
                status: "completed",
                senderThreadId: nativeThreadId,
                receiverThreadIds: ["closure-existing-child"],
                agentsStates: {
                  "closure-existing-child": { status: "completed", message: null },
                },
              },
            },
          },
        },
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
      ],
      closure: { version: 1, state: "open", reason: "native_child_observed" } as const,
    },
    {
      name: "leaves a turn open when Codex reviews an approval with its auto reviewer",
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        {
          type: "emit_inbound" as const,
          label: "auto review started",
          frame: {
            method: "item/autoApprovalReview/started",
            params: {
              threadId: nativeThreadId,
              turnId: nativeTurnId,
              reviewId: "closure-review",
              startedAtMs: 1782622441000,
              targetItemId: "closure-command",
              action: { type: "command", command: "git push", cwd: "/repo", source: "shell" },
              review: { status: "inProgress" },
            },
          },
        },
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
      ],
      closure: { version: 1, state: "open", reason: "native_child_observed" } as const,
    },
    {
      name: "leaves an interrupted turn open",
      status: "interrupted" as const,
      frames: (nativeThreadId: string, nativeTurnId: string) => [
        codexUsageFrame({ nativeThreadId, turnId: nativeTurnId, total: 10, last: 10 }),
      ],
      closure: { version: 1, state: "open", reason: "turn_not_completed" } as const,
    },
  ])("$name", (scenario) =>
    Effect.gen(function* () {
      const nativeThreadId = "closure-thread";
      const nativeTurnId = "closure-turn";
      const transcript = makeCodexReplayTranscript({
        scenario: "usage-closure",
        entries: [
          ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Measure this." }),
          ...scenario.frames(nativeThreadId, nativeTurnId),
          {
            type: "emit_inbound",
            label: "complete",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: makeCodexReplayTurn({
                  id: nativeTurnId,
                  status: "status" in scenario ? scenario.status : "completed",
                }),
              },
            },
          },
        ],
      });
      const harness = yield* makeCodexReplayHarness(transcript);
      yield* harness.runtime.startTurn(
        makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make("closure-attempt"),
          text: "Measure this.",
        }),
      );
      yield* harness.firstTerminal;
      const terminal = harness.events.find(
        (event) =>
          event.type === "provider_turn.updated" && event.providerTurn.usageClosure !== undefined,
      );
      assert.deepEqual(
        terminal?.type === "provider_turn.updated" ? terminal.providerTurn.usageClosure : null,
        scenario.closure,
      );
    }).pipe(Effect.scoped, Effect.provide(layerAdapterTest)),
  );

  it.effect("keeps an asynchronous Codex question actionable after the turn completes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = "async-question-thread";
        const nativeTurnId = "async-question-turn";
        const usage = {
          totalTokens: 15,
          inputTokens: 10,
          cachedInputTokens: 2,
          outputTokens: 5,
          reasoningOutputTokens: 1,
        };
        const transcript = makeCodexReplayTranscript({
          scenario: "async-question-and-billed-usage",
          entries: [
            ...codexReplayPreamble({
              nativeThreadId,
              nativeTurnId,
              prompt: "Continue while I decide.",
            }),
            {
              type: "emit_inbound",
              label: "question",
              frame: {
                method: "item/completed",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  item: {
                    type: "agentMessage",
                    id: "async-question-item",
                    text: "Which branch?",
                    delivery: "async",
                    questions: [{ title: "Which branch?", options: ["main", "dev"] }],
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "usage",
              frame: {
                method: "thread/tokenUsage/updated",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  tokenUsage: { total: usage, last: usage, modelContextWindow: 200_000 },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "complete",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
                },
              },
            },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("async-question-attempt"),
            text: "Continue while I decide.",
          }),
        );
        yield* harness.firstTerminal;
        const requests = harness.events.flatMap((event) =>
          event.type === "runtime_request.updated" ? [event.runtimeRequest] : [],
        );
        assert.lengthOf(requests, 1);
        assert.equal(requests[0]?.status, "pending");
        assert.deepEqual(requests[0]?.responseCapability, { type: "message" });
        const questionItem = harness.events.find(
          (event) =>
            event.type === "turn_item.updated" && event.turnItem.type === "user_input_request",
        );
        assert.equal(questionItem?.type, "turn_item.updated");
        if (
          questionItem?.type === "turn_item.updated" &&
          questionItem.turnItem.type === "user_input_request"
        ) {
          assert.deepEqual(
            questionItem.turnItem.questions[0]?.options.map((option) => option.label),
            ["main", "dev"],
          );
          assert.equal(questionItem.turnItem.responseMode, "message");
        }
        const questionNode = harness.events.find(
          (event) => event.type === "node.updated" && event.node.id === requests[0]?.nodeId,
        );
        assert.equal(
          questionNode?.type === "node.updated" && questionNode.node.countsForRun,
          false,
        );
        const contextReport = harness.events.find(
          (event) =>
            event.type === "provider_turn.updated" && event.providerTurn.tokenUsage !== undefined,
        );
        assert.equal(contextReport?.type, "provider_turn.updated");
        if (contextReport?.type === "provider_turn.updated") {
          assert.equal(
            contextReport.providerTurn.runAttemptId,
            RunAttemptId.make("async-question-attempt"),
          );
          assert.equal(contextReport.providerTurn.providerThreadId, harness.providerThread.id);
          assert.equal(contextReport.providerTurn.tokenUsage?.usedTokens, 15);
          assert.equal(contextReport.providerTurn.tokenUsage?.maxTokens, 200_000);
        }
        const completed = harness.events.find(
          (event) =>
            event.type === "provider_turn.updated" && event.providerTurn.status === "completed",
        );
        assert.equal(completed?.type, "provider_turn.updated");
        if (completed?.type === "provider_turn.updated") {
          assert.deepEqual(completed.providerTurn.turnTokenUsage, {
            usageStatus: "complete",
            usageScope: "main_agent",
            hasSubagents: false,
            inputTokens: 10,
            cachedInputTokens: 2,
            outputTokens: 5,
            reasoningTokens: 1,
          });
          assert.deepEqual(completed.providerTurn.usageClosure, {
            version: 1,
            state: "main_agent_only",
            witness: "event_stream",
            uncountedCompactions: 0,
          });
        }
        assert.isEmpty(assistantMessages(harness.events));
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect("preserves T3 context on the wire and restores it after compaction", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = "context-thread";
        const nativeTurnId = "context-turn";
        // An explicit Standard must reach Codex, or Codex falls back to Daybreak.
        const modelSelection = {
          ...CODEX_TEST_MODEL_SELECTION,
          options: [{ id: "cyberAccessProgram", value: "standard" }],
        };
        const params = yield* CodexAdapter.buildCodexTurnStartParams({
          nativeThreadId,
          codexInput: [{ type: "text", text: "work" }],
          runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
          modelSelection,
          hasT3Mcp: true,
          cyberAccess: { defaultProgram: "daybreakBlue" },
        });
        assert.include(
          Object.entries(params.additionalContext ?? {})
            .filter(([key]) => key.startsWith("t3_code_orchestration_"))
            .map(([, entry]) => entry.value)
            .join("\n"),
          "delegate_task",
        );
        const entries = codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "work" });
        const transcript = makeCodexReplayTranscript({
          scenario: "restore-context",
          entries: [
            ...entries.slice(0, 5),
            {
              type: "expect_outbound",
              label: "context turn",
              frame: { id: 3, method: "turn/start", params },
            },
            ...entries.slice(6),
            {
              type: "emit_inbound",
              label: "compacted",
              frame: {
                method: "item/completed",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  item: { type: "contextCompaction", id: "compact-context" },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "done",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
                },
              },
            },
            {
              type: "expect_outbound",
              label: "restore context",
              frame: {
                id: 4,
                method: "thread/inject_items",
                params: {
                  threadId: nativeThreadId,
                  items: Object.entries(params.additionalContext ?? {}).map(([key, entry]) => ({
                    type: "message",
                    role: "developer",
                    content: [{ type: "input_text", text: `<${key}>${entry.value}</${key}>` }],
                  })),
                },
              },
            },
            { type: "emit_inbound", label: "restored", frame: { id: 4, result: {} } },
          ],
        });
        // Codex queues items injected mid-turn as pending input and samples again.
        const wireOrder: Array<string> = [];
        const restoreRequested = yield* Deferred.make<void>();
        const harness = yield* makeCodexReplayHarness(
          transcript,
          undefined,
          (method) =>
            method === "thread/inject_items"
              ? Effect.sync(() => wireOrder.push(method)).pipe(
                  Effect.andThen(Deferred.succeed(restoreRequested, undefined)),
                )
              : Effect.void,
          undefined,
          undefined,
          undefined,
          undefined,
          (method) =>
            Effect.sync(() => {
              if (method === "item/completed" || method === "turn/completed")
                wireOrder.push(method);
            }),
          Effect.succeed<ReadonlyArray<ServerProviderModel>>([
            {
              slug: modelSelection.model,
              name: modelSelection.model,
              isCustom: false,
              capabilities: {
                optionDescriptors: [
                  {
                    id: "cyberAccessProgram",
                    label: "Cyber Access",
                    type: "select",
                    options: [
                      { id: "standard", label: "Standard" },
                      { id: "daybreakBlue", label: "Daybreak Blue", isDefault: true },
                    ],
                    currentValue: "daybreakBlue",
                  },
                ],
              },
            },
          ]),
        );
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("test"),
          threadId: harness.threadId,
          providerSessionId: "context-session",
          providerInstanceId: ProviderInstanceId.make("codex"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: true,
        });
        yield* harness.runtime.startTurn({
          ...makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("context-attempt"),
            text: "work",
          }),
          modelSelection,
        });
        yield* harness.firstTerminal;
        yield* Deferred.await(restoreRequested);
        assert.equal(harness.terminalEvents()[0]?.status, "completed");
        assert.deepEqual(
          wireOrder,
          ["item/completed", "turn/completed", "thread/inject_items"],
          "restored T3 context while the compacting native turn was still running",
        );
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect.each([
    "recover",
    "late-interrupt",
    "stalled-interrupt",
    "repeated-interrupt",
    "completion-only",
    "exhaust",
    "exhaust-completion-only",
    "stop",
    "stop-continued",
    "stop-starting",
    "started-first",
    "completed-first",
    "new-run",
    "steer",
    "start-fails",
    "keep-changed-tier",
  ] as const)("handles terminal Codex failures when retries %s", (outcome) =>
    Effect.scoped(
      Effect.gen(function* () {
        const scenario = `capacity-${outcome}`;
        const nativeThreadId = `native-${scenario}`;
        const nativeTurnId = (attempt: number) => `${nativeThreadId}-${attempt}`;
        const prompt = "Continue the task.";
        // Interleave capacity failures so each kind must keep its own count.
        const isInterrupt = (attempt: number) =>
          outcome === "late-interrupt" ||
          outcome === "stalled-interrupt" ||
          (outcome === "repeated-interrupt" && (attempt === 1 || attempt === 3));
        const turnError = (attempt: number) =>
          isInterrupt(attempt)
            ? {
                message:
                  '{"type":"error","status":400,"error":{"message":"no active upstream websocket for response.interrupt","type":"invalid_request_error"}}',
                codexErrorInfo: "other",
              }
            : {
                message: "Selected model is at capacity. Please try a different model.",
                codexErrorInfo: "serverOverloaded",
              };
        const failureEntries = (attempt: number): Array<CodexReplay.CodexAppServerReplayEntry> => [
          ...(isInterrupt(attempt)
            ? [
                {
                  type: "emit_inbound" as const,
                  frame: {
                    method: "item/completed",
                    params: {
                      threadId: nativeThreadId,
                      turnId: nativeTurnId(attempt),
                      item: {
                        type: "userMessage",
                        id: nativeTurnId(attempt),
                        content: [
                          {
                            type: "text",
                            text: attempt === 0 ? prompt : "Change of plan.",
                            text_elements: [],
                          },
                        ],
                      },
                    },
                  },
                },
              ]
            : []),
          {
            type: "emit_inbound",
            frame: {
              method: "error",
              params: {
                threadId: nativeThreadId,
                turnId: nativeTurnId(attempt),
                willRetry: false,
                error: turnError(attempt),
              },
            },
          },
          {
            type: "emit_inbound",
            frame: {
              method: "turn/completed",
              params: {
                threadId: nativeThreadId,
                turn: {
                  ...makeCodexReplayTurn({ id: nativeTurnId(attempt), status: "failed" }),
                  error: turnError(attempt),
                },
              },
            },
          },
        ];
        const entries = codexReplayPreamble({
          nativeThreadId,
          nativeTurnId: nativeTurnId(0),
          prompt,
        });
        // A speed picked while the first attempt runs; the retry must not send the old one.
        const changedTier = outcome === "keep-changed-tier" ? "fast" : undefined;
        if (changedTier !== undefined) {
          entries.push(
            {
              type: "expect_outbound",
              label: "thread/settings/update",
              frame: {
                id: 4,
                method: "thread/settings/update",
                params: { threadId: nativeThreadId, serviceTier: changedTier },
              },
            },
            { type: "emit_inbound", frame: { id: 4, result: {} } },
          );
        }
        entries.push(
          ...(outcome === "completion-only" || outcome === "exhaust-completion-only"
            ? failureEntries(0).slice(1)
            : failureEntries(0)),
        );
        if (outcome === "completion-only") entries.push(...failureEntries(0).slice(1));
        // A live rename between attempts must not be undone by the retry.
        const renamedBeforeRetry = outcome === "started-first";
        if (renamedBeforeRetry) {
          entries.push(
            {
              type: "expect_outbound",
              frame: {
                id: 4,
                method: "thread/name/set",
                params: { threadId: nativeThreadId, name: "Renamed" },
              },
            },
            { type: "emit_inbound", frame: { id: 4, result: {} } },
          );
        }
        const retries = outcome.startsWith("exhaust")
          ? 5
          : outcome === "repeated-interrupt"
            ? 3
            : outcome === "stop"
              ? 0
              : 1;
        const steeredText = "Use the smaller change.";
        for (let attempt = 1; attempt <= retries; attempt++) {
          const startId = 3 + attempt + (renamedBeforeRetry || changedTier !== undefined ? 1 : 0);
          const start = codexReplayPreamble({
            nativeThreadId,
            nativeTurnId: nativeTurnId(attempt),
            prompt,
          }).slice(-3);
          if (outcome === "stalled-interrupt") {
            start[1] = {
              type: "emit_inbound",
              label: "turn/start",
              frame: {
                id: 3,
                result: {
                  turn: {
                    ...makeCodexReplayTurn({ id: nativeTurnId(attempt), status: "inProgress" }),
                    startedAt: null,
                  },
                },
              },
            };
            const started = start[2];
            if (started?.type === "emit_inbound") start[2] = { ...started, afterMs: 10 * 60_000 };
          }
          if (
            outcome === "started-first" ||
            outcome === "stop-starting" ||
            outcome === "completed-first" ||
            outcome === "new-run"
          ) {
            start.splice(1, 0, ...start.splice(2, 1));
          }
          for (const entry of start) {
            if (entry.type === "expect_outbound") {
              entries.push({
                ...entry,
                frame: {
                  id: startId,
                  method: "turn/start",
                  params: {
                    threadId: nativeThreadId,
                    input: [],
                    cwd: "/workspace",
                    model: "gpt-5.4",
                    approvalPolicy: "never",
                    approvalsReviewer: "user",
                    sandboxPolicy: { type: "dangerFullAccess" },
                    summary: "auto",
                    collaborationMode: { mode: "default", settings: { model: "gpt-5.4" } },
                    ...(changedTier === undefined ? {} : { serviceTier: changedTier }),
                  },
                },
              });
            } else if (entry.type === "emit_inbound" && entry.label === "turn/start") {
              if (outcome === "completed-first" || outcome === "new-run")
                entries.push({
                  type: "emit_inbound",
                  frame: {
                    method: "turn/completed",
                    params: {
                      threadId: nativeThreadId,
                      turn: makeCodexReplayTurn({ id: nativeTurnId(attempt), status: "completed" }),
                    },
                  },
                });
              if (outcome === "new-run") {
                entries.push(
                  ...codexReplayPreamble({
                    nativeThreadId,
                    nativeTurnId: nativeTurnId(2),
                    prompt: "Next task.",
                  })
                    .slice(-3)
                    .map((next, index) => (index < 2 ? withReplayRequestId(next, 5) : next)),
                  ...failureEntries(2),
                );
              }
              entries.push(
                outcome === "start-fails"
                  ? {
                      type: "emit_inbound",
                      frame: {
                        id: startId,
                        error: { code: -32603, message: "Start failed" },
                      },
                    }
                  : withReplayRequestId(entry, startId),
              );
            } else if (outcome !== "start-fails") {
              entries.push(
                outcome === "stop-starting" && entry.type === "emit_inbound"
                  ? { ...entry, afterMs: 1_000 }
                  : entry,
              );
              if (outcome === "stop-starting") {
                entries.push(
                  {
                    type: "expect_outbound",
                    frame: {
                      id: 5,
                      method: "turn/interrupt",
                      params: { threadId: nativeThreadId, turnId: nativeTurnId(attempt) },
                    },
                  },
                  { type: "emit_inbound", frame: { id: 5, result: {} } },
                );
              }
            }
          }
          if (outcome.startsWith("exhaust"))
            entries.push(
              ...(outcome === "exhaust-completion-only"
                ? failureEntries(attempt).slice(1)
                : failureEntries(attempt)),
            );
          if (outcome === "repeated-interrupt") entries.push(...failureEntries(attempt));
          if (
            outcome === "recover" ||
            outcome === "late-interrupt" ||
            outcome === "keep-changed-tier" ||
            outcome === "completion-only" ||
            outcome === "started-first" ||
            outcome === "stop-starting"
          ) {
            if (outcome !== "stop-starting") {
              entries.push({
                type: "emit_inbound",
                frame: {
                  method: "item/completed",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId(attempt),
                    item: {
                      type: "agentMessage",
                      id: `msg-${nativeTurnId(attempt)}`,
                      text: "Done.",
                    },
                  },
                },
              });
            }
            entries.push({
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({
                    id: nativeTurnId(attempt),
                    status: outcome === "stop-starting" ? "interrupted" : "completed",
                  }),
                },
              },
            });
          }
          if (
            outcome === "stop-continued" ||
            outcome === "stalled-interrupt" ||
            outcome === "steer"
          ) {
            const steering = outcome === "steer";
            entries.push(
              {
                type: "expect_outbound",
                frame: {
                  id: 5,
                  method: steering ? "turn/steer" : "turn/interrupt",
                  params: steering
                    ? {
                        threadId: nativeThreadId,
                        clientUserMessageId: "message-capacity-steer",
                        expectedTurnId: nativeTurnId(attempt),
                        input: [{ type: "text", text: steeredText }],
                      }
                    : { threadId: nativeThreadId, turnId: nativeTurnId(attempt) },
                },
              },
              {
                type: "emit_inbound",
                frame: { id: 5, result: steering ? { turnId: nativeTurnId(attempt) } : {} },
              },
              {
                type: "emit_inbound",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: makeCodexReplayTurn({
                      id: nativeTurnId(attempt),
                      status: steering ? "completed" : "interrupted",
                    }),
                  },
                },
              },
            );
          }
        }
        const milestones = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        const starts: Array<unknown> = [];
        const retryStarted = yield* Deferred.make<void>();
        const interrupts: Array<unknown> = [];
        const harness = yield* makeCodexReplayHarness(
          makeCodexReplayTranscript({ scenario, entries }),
          (event) =>
            event.type === "turn.terminal" ||
            (event.type === "turn_item.updated" &&
              event.turnItem.type === "error" &&
              event.turnItem.status === "running")
              ? Queue.offer(milestones, event)
              : Effect.void,
          (method, params) =>
            Effect.gen(function* () {
              if (method === "turn/interrupt") interrupts.push(params);
              if (method === "turn/start") {
                starts.push(params);
                if (starts.length === 2) yield* Deferred.succeed(retryStarted, undefined);
              }
            }),
        );
        const turnInput = makeCodexTestTurnInput({
          threadId: harness.threadId,
          providerThread: harness.providerThread,
          now: yield* DateTime.now,
          attemptId: RunAttemptId.make(scenario),
          text: prompt,
        });
        yield* harness.runtime.startTurn(turnInput);
        if (changedTier !== undefined) {
          yield* harness.until(() =>
            harness.events.some(
              (event) =>
                event.type === "provider_turn.updated" &&
                event.providerTurn.nativeTurnRef?.nativeId === nativeTurnId(0),
            ),
          );
          yield* (
            harness.runtime.applyModelSelection?.({
              providerThread: harness.providerThread,
              modelSelection: {
                ...CODEX_TEST_MODEL_SELECTION,
                options: [{ id: "serviceTier", value: changedTier }],
              },
            }) ?? Effect.void
          );
        }
        for (let attempt = 1; attempt <= Math.max(retries, 1); attempt++) {
          const milestone = yield* Queue.take(milestones);
          assert.equal(milestone.type, "turn_item.updated");
          if (milestone.type !== "turn_item.updated" || milestone.turnItem.type !== "error") return;
          const providerTurnId = milestone.turnItem.providerTurnId;
          assert.isNotNull(providerTurnId);
          if (providerTurnId === null) return;
          const retryAttempt =
            outcome === "repeated-interrupt" && attempt > 1 ? attempt - 1 : attempt;
          const retryDelayMs = Math.min(2_000 * 2 ** (retryAttempt - 1), 30_000);
          assert.deepEqual(milestone.turnItem.retry, {
            attempt: retryAttempt,
            maxAttempts: isInterrupt(attempt - 1) ? 2 : 5,
            retryDelayMs,
          });
          assert.isEmpty(harness.terminalEvents());
          if (outcome === "stop") {
            yield* harness.runtime.interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId,
            });
          }
          const steering =
            outcome === "steer"
              ? yield* harness.runtime
                  .steerTurn({
                    ...turnInput,
                    providerTurnId,
                    message: { ...turnInput.message, text: steeredText },
                  })
                  .pipe(Effect.forkScoped)
              : undefined;
          if (renamedBeforeRetry) {
            yield* harness.runtime.applyThreadTitle!({
              providerThread: harness.providerThread,
              title: "Renamed",
            });
          }
          yield* TestClock.adjust(retryDelayMs);
          if (outcome === "stop-starting") {
            yield* Deferred.await(retryStarted);
            const stopping = yield* harness.runtime
              .interruptTurn({ providerThread: harness.providerThread, providerTurnId })
              .pipe(Effect.forkScoped);
            yield* TestClock.adjust("1 second");
            yield* Fiber.join(stopping);
          }
          if (steering !== undefined) yield* Fiber.join(steering);
          if (outcome === "stop-continued" || outcome === "stalled-interrupt") {
            yield* harness.until(() =>
              harness.events.some(
                (event) =>
                  event.type === "provider_turn.updated" &&
                  event.providerTurn.nativeTurnRef?.nativeId === nativeTurnId(1),
              ),
            );
            if (outcome === "stalled-interrupt") {
              yield* TestClock.adjust(10 * 60_000 - retryDelayMs - 1);
              assert.isEmpty(harness.terminalEvents());
              yield* TestClock.adjust(1);
              assert.equal(harness.terminalEvents()[0]?.status, "failed");
              assert.isEmpty(interrupts);
              yield* TestClock.adjust(retryDelayMs);
              assert.deepEqual(interrupts, [{ threadId: nativeThreadId, turnId: nativeTurnId(1) }]);
            } else {
              yield* harness.runtime.interruptTurn({
                providerThread: harness.providerThread,
                providerTurnId,
              });
            }
          }
        }
        yield* harness.awaitTerminal(1);
        if (outcome === "new-run") {
          assert.equal((yield* Queue.take(milestones)).type, "turn.terminal");
          yield* harness.runtime.startTurn({
            ...turnInput,
            attemptId: RunAttemptId.make("capacity-next-task"),
            message: { ...turnInput.message, text: "Next task." },
          });
          const nextRetry = yield* Queue.take(milestones);
          assert.equal(nextRetry.type, "turn_item.updated");
          if (nextRetry.type !== "turn_item.updated" || nextRetry.turnItem.type !== "error") return;
          assert.equal(nextRetry.turnItem.retry?.attempt, 1);
          return;
        }
        const terminal = harness.terminalEvents()[0];
        assert.equal(
          terminal?.status,
          outcome === "recover" ||
            outcome === "late-interrupt" ||
            outcome === "keep-changed-tier" ||
            outcome === "completion-only" ||
            outcome === "steer" ||
            outcome === "started-first" ||
            outcome === "completed-first"
            ? "completed"
            : outcome === "stop" || outcome === "stop-continued" || outcome === "stop-starting"
              ? "interrupted"
              : "failed",
        );
        assert.lengthOf(starts, 1 + retries);
        assert.lengthOf(harness.terminalEvents(), 1);
        if (outcome.startsWith("exhaust")) {
          assert.isTrue(terminal?.failure?.retryable);
          const failure = terminal!.failure!;
          const database = CapacitySqlite.layerMemory;
          yield* Effect.gen(function* () {
            const coordinator = yield* CapacityRecovery.RecoveryCoordinator;
            const item = capacityErrorItem(capacityRun);
            if (item.type !== "error") return yield* Effect.die("Expected error fixture");
            const projection = {
              thread: capacityThread(capacityRun),
              runs: [capacityRun],
              turnItems: [{ ...item, failure }],
              runtimeRequests: [],
              limitResumeAt: null,
            };
            const first = yield* coordinator.observe(projection, false);
            assert.equal(first?.state, "retry_pending");
            assert.isTrue(first?.retryUsed);
            assert.deepEqual(yield* coordinator.observe(projection, false), first);
            const command = capacityRetryCommand(first!, 0);
            assert.equal(command?.type, "message.dispatch");
            if (command?.type === "message.dispatch") {
              assert.notEqual(command.text, prompt);
              assert.deepEqual(command.modelSelection, capacityRun.modelSelection);
            }
            assert.equal((yield* coordinator.observe(projection, true))?.state, "cancelled");
            const stoppedOutcome = yield* CapacityHistory.readRecoveryOutcome(capacityRun.id);
            assert.equal(stoppedOutcome?.status, "decided");
            yield* coordinator.observe(projection, false);
            assert.deepEqual(
              yield* CapacityHistory.readRecoveryOutcome(capacityRun.id),
              stoppedOutcome,
            );
          }).pipe(
            Effect.provide(
              CapacityRecovery.layer.pipe(
                Layer.provideMerge(database),
                Layer.provide(CapacitySettings.layerTest()),
              ),
            ),
          );
        }

        assert.lengthOf(
          harness.events.filter(
            (event) =>
              event.type === "provider_turn.updated" && event.providerTurn.status === "running",
          ),
          outcome === "start-fails" ? 1 : 1 + retries,
        );
        const retryItems = harness.events.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "error"
            ? [event.turnItem]
            : [],
        );
        assert.isTrue(
          ["completed", "failed", "interrupted"].includes(retryItems.at(-1)?.status ?? ""),
        );
        assert.lengthOf(new Set(retryItems.map((item) => item.id)), 1);

        if (outcome === "recover" || outcome === "late-interrupt") {
          const fs = yield* FileSystem.FileSystem;
          const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-capacity-retry-" });
          const localTranscript = yield* decodeReplayTranscriptJson(
            (yield* encodeReplayTranscriptJson(
              makeCodexReplayTranscript({ scenario, entries }),
            )).replaceAll(yield* encodeStringJson("/workspace"), yield* encodeStringJson(cwd)),
          );
          const driver = yield* CodexReplay.makeReplayDriver(
            withConfigReads(localTranscript, "Capacity retry"),
          );
          yield* Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
            const threadId = ThreadId.make("thread:capacity-retry");
            yield* orchestrator.dispatch({
              type: "thread.create",
              commandId: CommandId.make("create-capacity-retry"),
              threadId,
              projectId: ProjectId.make("project:capacity-retry"),
              title: "Capacity retry",
              modelSelection: CODEX_TEST_MODEL_SELECTION,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: cwd,
              createdBy: "user",
              creationSource: "web",
            });
            const retrying = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) =>
                  event.type === "turn-item.updated" &&
                  event.payload.type === "error" &&
                  event.payload.retry != null &&
                  event.payload.status === "running",
              ),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("start-capacity-retry"),
              threadId,
              messageId: MessageId.make("message:capacity-retry"),
              text: prompt,
              attachments: [],
              createdBy: "user",
              creationSource: "web",
              dispatchMode: { type: "start_immediately" },
            });
            yield* worker.drain();
            yield* Fiber.join(retrying);
            assert.equal(
              (yield* orchestrator.getThreadProjection(threadId)).runs.at(-1)?.status,
              "running",
            );
            const completed = yield* orchestrator.streamDomainEvents.pipe(
              Stream.filter(
                (event) => event.type === "run.updated" && event.payload.status === "completed",
              ),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            yield* TestClock.adjust("2 seconds");
            yield* Fiber.join(completed);
            yield* worker.drain();
            const projection = yield* orchestrator.getThreadProjection(threadId);
            assert.lengthOf(projection.runs, 1);
            assert.equal(projection.runs.at(-1)?.status, "completed");
            assert.deepEqual(
              projection.providerTurns.map((turn) => turn.status),
              ["failed", "completed"],
            );
            assert.lengthOf(
              projection.messages.filter((message) => message.role === "user"),
              1,
            );
            assert.isNull((yield* Ref.get(driver.state)).failure);
          }).pipe(
            Effect.provide(
              ProviderReplayHarness.layerWithRegistry(
                { name: "codex-capacity-retry", runtimePolicyOverride: { cwd } },
                CodexAdapterTestkit.layer({ transcript: localTranscript, driver }),
                { runEffectWorker: false },
              ),
            ),
          );
        }
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect("resolves retryable app-server errors on resumed provider activity", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scenario = "codex-provider-api-retry";
        const nativeThreadId = `native-${scenario}-thread`;
        const nativeTurnId = `native-${scenario}-turn`;
        const transcript = makeCodexReplayTranscript({
          scenario,
          entries: [
            ...codexReplayPreamble({
              nativeThreadId,
              nativeTurnId,
              prompt: "Open github.com.",
            }),
            {
              type: "emit_inbound",
              label: "error/retry",
              frame: {
                method: "error",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  willRetry: true,
                  error: {
                    message: "Reconnecting... 2/5",
                    additionalDetails: "The response stream disconnected.",
                    codexErrorInfo: {
                      responseStreamDisconnected: { httpStatusCode: 529 },
                    },
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "error/retry/waiting-for-network",
              frame: {
                method: "error",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  willRetry: true,
                  error: {
                    message: "Reconnecting... waiting for network",
                    additionalDetails: "Connection failed: error sending request",
                    codexErrorInfo: {
                      responseStreamDisconnected: { httpStatusCode: null },
                    },
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "item/started/after-retry",
              frame: {
                method: "item/started",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  startedAtMs: 1782622445000,
                  item: {
                    type: "commandExecution",
                    id: "command-after-provider-retry",
                    command: "pwd",
                    cwd: "/workspace",
                    processId: "42",
                    source: "unifiedExecStartup",
                    status: "inProgress",
                    commandActions: [{ type: "unknown", command: "pwd" }],
                    aggregatedOutput: null,
                    exitCode: null,
                    durationMs: null,
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "item/completed/after-retry",
              frame: {
                method: "item/completed",
                params: {
                  threadId: nativeThreadId,
                  turnId: nativeTurnId,
                  completedAtMs: 1782622445010,
                  item: {
                    type: "commandExecution",
                    id: "command-after-provider-retry",
                    command: "pwd",
                    cwd: "/workspace",
                    processId: "42",
                    source: "unifiedExecStartup",
                    status: "completed",
                    commandActions: [{ type: "unknown", command: "pwd" }],
                    aggregatedOutput: "/workspace\n",
                    exitCode: 0,
                    durationMs: 10,
                  },
                },
              },
            },
            {
              type: "emit_inbound",
              label: "turn/completed",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: makeCodexReplayTurn({ id: nativeTurnId, status: "completed" }),
                },
              },
            },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript);
        const now = yield* DateTime.now;
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now,
            attemptId: RunAttemptId.make("attempt-codex-provider-api-retry"),
            text: "Open github.com.",
          }),
        );
        yield* harness.awaitTerminal(1);

        const retryItems = harness.events.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "error" &&
          event.turnItem.retry !== undefined
            ? [event.turnItem]
            : [],
        );
        assert.lengthOf(retryItems, 3);
        assert.equal(retryItems[0]?.status, "running");
        assert.equal(retryItems[0]?.failure.code, "responseStreamDisconnected");
        assert.equal(retryItems[0]?.failure.class, "transport_error");
        assert.equal(retryItems[0]?.failure.retryable, true);
        assert.deepEqual(retryItems[0]?.retry, {
          attempt: 2,
          maxAttempts: 5,
          retryDelayMs: null,
        });
        assert.deepEqual(retryItems[1]?.retry, {
          attempt: 3,
          maxAttempts: null,
          retryDelayMs: null,
        });
        assert.equal(retryItems[2]?.id, retryItems[0]?.id);
        assert.equal(retryItems[2]?.status, "completed");
        assert.equal(retryItems[2]?.title, "Provider recovered");

        const recoveredIndex = harness.events.findIndex(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "error" &&
            event.turnItem.status === "completed",
        );
        const resumedCommandIndex = harness.events.findIndex(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.type === "command_execution" &&
            event.turnItem.input === "pwd",
        );
        const terminalIndex = harness.events.findIndex((event) => event.type === "turn.terminal");
        assert.isAtLeast(recoveredIndex, 0);
        assert.isAbove(resumedCommandIndex, recoveredIndex);
        assert.isAbove(terminalIndex, resumedCommandIndex);
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  const BG_SCENARIO = "codex-bg-exec-wake";

  const BG_NATIVE_THREAD = "native-codex-bg-thread";

  const BG_NATIVE_TURN = "native-codex-bg-turn";

  const BG_COMMAND_ITEM = "call-codex-bg-command";

  const BG_COMMAND = "sleep 20 && echo CODEX_BG_WAKE_DONE";

  const BG_PROMPT = "Start the sleep in the background and reply STARTED.";

  const backgroundCommandItem = (status: "inProgress" | "completed"): Record<string, unknown> => ({
    type: "commandExecution",
    id: BG_COMMAND_ITEM,
    command: BG_COMMAND,
    cwd: "/workspace",
    processId: "4242",
    source: "unifiedExecStartup",
    status,
    commandActions: [{ type: "unknown", command: BG_COMMAND }],
    aggregatedOutput: status === "completed" ? "CODEX_BG_WAKE_DONE\n" : null,
    exitCode: status === "completed" ? 0 : null,
    durationMs: status === "completed" ? 25_000 : null,
  });

  const backgroundExecTranscript = makeCodexReplayTranscript({
    scenario: BG_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: BG_NATIVE_THREAD,
        nativeTurnId: BG_NATIVE_TURN,
        prompt: BG_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/started/command",
        frame: {
          method: "item/started",
          params: {
            item: backgroundCommandItem("inProgress"),
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            startedAtMs: 1782622440500,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/completed/root-answer",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "agentMessage",
              id: "root-answer-bg",
              text: "STARTED",
              phase: "final_answer",
              memoryCitation: null,
            },
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed",
        frame: {
          method: "turn/completed",
          params: {
            threadId: BG_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: BG_NATIVE_TURN, status: "completed" }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/completed/command-late",
        afterMs: 30_000,
        frame: {
          method: "item/completed",
          params: {
            item: backgroundCommandItem("completed"),
            threadId: BG_NATIVE_THREAD,
            turnId: BG_NATIVE_TURN,
            completedAtMs: 1782622465500,
          },
        },
      },
    ],
  });

  // A completed turn asks Codex which retained commands still have a live terminal.
  const backgroundTerminalLive = (id: number) => [
    {
      type: "expect_outbound" as const,
      label: "list-live-background-terminals",
      frame: {
        id,
        method: "thread/backgroundTerminals/list",
        params: { threadId: BG_NATIVE_THREAD },
      },
    },
    {
      type: "emit_inbound" as const,
      label: "list-live-background-terminals",
      frame: { id, result: { data: [{ processId: "4242" }], nextCursor: null } },
    },
  ];

  const INTERRUPT_SCENARIO = "codex-interrupt-mid-command";

  const INTERRUPT_NATIVE_THREAD = "native-codex-interrupt-thread";

  const INTERRUPT_NATIVE_TURN = "native-codex-interrupt-turn";

  const INTERRUPT_COMMAND_ITEM = "exec-codex-interrupt-command";

  const INTERRUPT_COMMAND_ITEM_TWO = "exec-codex-interrupt-command-two";

  const INTERRUPT_CHILD_COMMAND_ITEM = "exec-codex-interrupt-child-command";

  const INTERRUPT_CHILD_NATIVE_THREAD = "native-codex-interrupt-child-thread";

  const INTERRUPT_CHILD_NATIVE_TURN = "native-codex-interrupt-child-turn";

  const INTERRUPT_COMMAND = "bash -c 'sleep 30; echo SHOULD_NOT_FINISH_CMD_INTERRUPT_FIXTURE'";

  const INTERRUPT_COMMAND_TWO = "bash -c 'sleep 20; echo SECOND_COMMAND'";

  const INTERRUPT_PROMPT = "Run a long foreground command and wait until interrupted.";

  const interruptCommandItem = (status: "inProgress" | "completed"): Record<string, unknown> => ({
    type: "commandExecution",
    id: INTERRUPT_COMMAND_ITEM,
    command: INTERRUPT_COMMAND,
    cwd: "/workspace",
    processId: "57680",
    source: "unifiedExecStartup",
    status,
    commandActions: [{ type: "unknown", command: INTERRUPT_COMMAND }],
    aggregatedOutput: status === "completed" ? "SHOULD_NOT_FINISH_CMD_INTERRUPT_FIXTURE\n" : null,
    exitCode: status === "completed" ? 0 : null,
    durationMs: status === "completed" ? 30_000 : null,
  });

  const interruptMidCommandTranscript = makeCodexReplayTranscript({
    scenario: INTERRUPT_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: INTERRUPT_NATIVE_THREAD,
        nativeTurnId: INTERRUPT_NATIVE_TURN,
        prompt: INTERRUPT_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/started/command",
        frame: {
          method: "item/started",
          params: {
            item: interruptCommandItem("inProgress"),
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
            startedAtMs: 1782622440500,
          },
        },
      },
      {
        type: "expect_outbound",
        label: "turn/interrupt",
        frame: {
          id: 4,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt",
        frame: { id: 4, result: {} },
      },
      {
        type: "emit_inbound",
        label: "item/started/command-two-after-interrupt-response",
        frame: {
          method: "item/started",
          params: {
            item: {
              ...interruptCommandItem("inProgress"),
              id: INTERRUPT_COMMAND_ITEM_TWO,
              command: INTERRUPT_COMMAND_TWO,
              processId: "57681",
              commandActions: [{ type: "unknown", command: INTERRUPT_COMMAND_TWO }],
            },
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
            startedAtMs: 1782622440600,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_NATIVE_TURN,
              status: "interrupted",
            }),
          },
        },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/terminate/one",
        frame: {
          id: 5,
          method: "thread/backgroundTerminals/terminate",
          params: { threadId: INTERRUPT_NATIVE_THREAD, processId: "57680" },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/terminate/one",
        frame: { id: 5, result: { terminated: false } },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/list/after-false",
        frame: {
          id: 6,
          method: "thread/backgroundTerminals/list",
          params: { threadId: INTERRUPT_NATIVE_THREAD },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/list/after-false",
        frame: { id: 6, result: { data: [], nextCursor: null } },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/terminate/two",
        frame: {
          id: 7,
          method: "thread/backgroundTerminals/terminate",
          params: { threadId: INTERRUPT_NATIVE_THREAD, processId: "57681" },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/terminate/two",
        frame: { id: 7, result: { terminated: true } },
      },
      {
        type: "emit_inbound",
        label: "item/completed/command-late",
        afterMs: 30_000,
        frame: {
          method: "item/completed",
          params: {
            item: interruptCommandItem("completed"),
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
            completedAtMs: 1782622465500,
          },
        },
      },
    ],
  });

  const interruptSubagentCommandTranscript = makeCodexReplayTranscript({
    scenario: "codex-interrupt-subagent-command",
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: INTERRUPT_NATIVE_THREAD,
        nativeTurnId: INTERRUPT_NATIVE_TURN,
        prompt: INTERRUPT_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/completed/subAgentActivity-started",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "subAgentActivity",
              id: "call-codex-interrupt-subagent",
              kind: "started",
              agentThreadId: INTERRUPT_CHILD_NATIVE_THREAD,
              agentPath: "/root/stop_hold",
            },
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/started/child",
        frame: {
          method: "turn/started",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_CHILD_NATIVE_TURN,
              status: "inProgress",
            }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "item/started/child-command",
        frame: {
          method: "item/started",
          params: {
            item: {
              ...interruptCommandItem("inProgress"),
              id: INTERRUPT_CHILD_COMMAND_ITEM,
              processId: "57682",
            },
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turnId: INTERRUPT_CHILD_NATIVE_TURN,
            startedAtMs: 1782622441500,
          },
        },
      },
      {
        type: "expect_outbound",
        label: "turn/interrupt/root",
        frame: {
          id: 4,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turnId: INTERRUPT_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt/root",
        frame: { id: 4, result: {} },
      },
      {
        type: "expect_outbound",
        label: "turn/interrupt/child",
        frame: {
          id: 5,
          method: "turn/interrupt",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turnId: INTERRUPT_CHILD_NATIVE_TURN,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/interrupt/child",
        frame: { id: 5, result: {} },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/terminate/child",
        frame: {
          id: 6,
          method: "thread/backgroundTerminals/terminate",
          params: { threadId: INTERRUPT_CHILD_NATIVE_THREAD, processId: "57682" },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/terminate/child",
        frame: { id: 6, result: { terminated: true } },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/root",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: INTERRUPT_NATIVE_TURN, status: "interrupted" }),
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/child-completed-race",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_CHILD_NATIVE_THREAD,
            turn: makeCodexReplayTurn({
              id: INTERRUPT_CHILD_NATIVE_TURN,
              status: "completed",
            }),
          },
        },
      },
      { type: "runtime_exit", status: "success" },
    ],
  });

  it.effect("keeps a cut-in's unacknowledged Codex turn observable for retry", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const running = yield* Deferred.make<void>();
        const tail = yield* Deferred.make<void>();
        const transcript = makeCodexReplayTranscript({
          scenario: "codex-cut-in-request-failure",
          entries: [
            ...codexReplayPreamble({
              nativeThreadId: INTERRUPT_NATIVE_THREAD,
              nativeTurnId: INTERRUPT_NATIVE_TURN,
              prompt: INTERRUPT_PROMPT,
            }),
            {
              type: "emit_inbound",
              label: "command running",
              frame: {
                method: "item/started",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  turnId: INTERRUPT_NATIVE_TURN,
                  item: interruptCommandItem("inProgress"),
                },
              },
            },
            {
              type: "expect_outbound",
              label: "failed interrupt request",
              frame: {
                id: 4,
                method: "turn/interrupt",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  turnId: INTERRUPT_NATIVE_TURN,
                },
              },
            },
            {
              type: "emit_inbound",
              label: "native server rejects cancellation",
              frame: { id: 4, error: { code: -32000, message: "Cancellation unavailable" } },
            },
            {
              type: "emit_inbound",
              label: "work still running after rejected cancel",
              frame: {
                method: "item/completed",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  turnId: INTERRUPT_NATIVE_TURN,
                  item: {
                    id: "message-after-failed-cancel",
                    type: "agentMessage",
                    phase: "commentary",
                    text: "STILL_RUNNING_AFTER_FAILED_CANCEL",
                  },
                },
              },
            },
            {
              type: "expect_outbound",
              label: "retry interrupt",
              frame: {
                id: 5,
                method: "turn/interrupt",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  turnId: INTERRUPT_NATIVE_TURN,
                },
              },
            },
            { type: "emit_inbound", frame: { id: 5, result: {} } },
            {
              type: "emit_inbound",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  turn: makeCodexReplayTurn({ id: INTERRUPT_NATIVE_TURN, status: "interrupted" }),
                },
              },
            },
            {
              type: "expect_outbound",
              label: "terminate retained terminal on retry",
              frame: {
                id: 6,
                method: "thread/backgroundTerminals/terminate",
                params: {
                  threadId: INTERRUPT_NATIVE_THREAD,
                  processId: "57680",
                },
              },
            },
            { type: "emit_inbound", frame: { id: 6, result: { terminated: true } } },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript, (event) => {
          if (
            event.type === "message.updated" &&
            event.message.text === "STILL_RUNNING_AFTER_FAILED_CANCEL"
          ) {
            return Deferred.succeed(tail, undefined);
          }
          if (event.type !== "turn_item.updated" || event.turnItem.type !== "command_execution")
            return Effect.void;
          if (event.turnItem.status === "running") return Deferred.succeed(running, undefined);
          return Effect.void;
        });
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-cut-in-request-failure"),
            text: INTERRUPT_PROMPT,
          }),
        );
        yield* Deferred.await(running);
        const providerTurnId = harness.events.find(
          (event) => event.type === "provider_turn.updated",
        )?.providerTurn.id;
        assert.isDefined(providerTurnId);
        const input = {
          providerThread: harness.providerThread,
          providerTurnId,
          requestRuntimeRestart: true,
          replacementFollows: true,
        } as const;
        const rejected = yield* harness.runtime.interruptTurn(input).pipe(Effect.exit);
        assert.equal(rejected._tag, "Failure");
        assert.isTrue(
          yield* harness.hasPendingBackgroundWork,
          "failed native cancellation must retain its work owner",
        );
        assert.lengthOf(
          harness.terminalEvents(),
          0,
          "an unacknowledged stop is not a terminal outcome",
        );
        yield* Deferred.await(tail);
        yield* harness.runtime.interruptTurn(input);
        yield* harness.firstTerminal;
        assert.equal(harness.terminalEvents()[0]?.status, "interrupted");
        assert.isFalse(yield* harness.hasPendingBackgroundWork);
        assert.equal(
          harness.events.filter(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "command_execution" &&
              event.turnItem.status === "interrupted",
          ).length,
          1,
        );
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  const childInterruptResponseIndex = interruptSubagentCommandTranscript.entries.findIndex(
    (entry) => entry.type === "emit_inbound" && entry.label === "turn/interrupt/child",
  );

  const rootInterruptResponseIndex = interruptSubagentCommandTranscript.entries.findIndex(
    (entry) => entry.type === "emit_inbound" && entry.label === "turn/interrupt/root",
  );

  const interruptSubagentRequestFailureTranscript = makeCodexReplayTranscript({
    scenario: "codex-interrupt-subagent-request-failure",
    entries: [
      ...interruptSubagentCommandTranscript.entries.slice(0, rootInterruptResponseIndex + 1),
      {
        type: "emit_inbound",
        label: "turn/completed/root-before-child-interrupt-failure",
        frame: {
          method: "turn/completed",
          params: {
            threadId: INTERRUPT_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: INTERRUPT_NATIVE_TURN, status: "interrupted" }),
          },
        },
      },
      ...interruptSubagentCommandTranscript.entries.slice(
        rootInterruptResponseIndex + 1,
        childInterruptResponseIndex,
      ),
      {
        type: "emit_inbound",
        label: "turn/interrupt/child",
        frame: {
          id: 5,
          error: { code: -32_000, message: "child interrupt request failed" },
        },
      },
      { type: "runtime_exit", status: "success" },
    ],
  });

  const interruptTerminationFailureTranscript = makeCodexReplayTranscript({
    scenario: "codex-interrupt-termination-failure",
    entries: [
      ...interruptMidCommandTranscript.entries
        .filter(
          (entry) => entry.type === "runtime_exit" || entry.label !== "item/completed/command-late",
        )
        .map((entry) =>
          entry.type === "emit_inbound" &&
          entry.label === "thread/backgroundTerminals/list/after-false"
            ? {
                ...entry,
                frame: {
                  id: 6,
                  result: {
                    data: [{ processId: "57680" }],
                    nextCursor: null,
                  },
                },
              }
            : entry,
        ),
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/terminate/one-retry",
        frame: {
          id: 8,
          method: "thread/backgroundTerminals/terminate",
          params: { threadId: INTERRUPT_NATIVE_THREAD, processId: "57680" },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/terminate/one-retry",
        frame: { id: 8, result: { terminated: false } },
      },
      {
        type: "expect_outbound",
        label: "thread/backgroundTerminals/list/after-false-retry",
        frame: {
          id: 9,
          method: "thread/backgroundTerminals/list",
          params: { threadId: INTERRUPT_NATIVE_THREAD },
        },
      },
      {
        type: "emit_inbound",
        label: "thread/backgroundTerminals/list/after-false-retry",
        frame: {
          id: 9,
          result: { data: [{ processId: "57680" }], nextCursor: null },
        },
      },
      { type: "runtime_exit", status: "success" },
    ],
  });

  it.effect("keeps the Codex root interruptible when a descendant rejects the cut-in", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const childRunning = yield* Deferred.make<void>();
        const childTail = yield* Deferred.make<void>();
        const transcript = makeCodexReplayTranscript({
          scenario: "codex-cut-in-root-hold-on-child-failure",
          entries: [
            ...interruptSubagentRequestFailureTranscript.entries.filter(
              (entry) => entry.type !== "runtime_exit",
            ),
            {
              type: "emit_inbound",
              label: "unreached child continues after failed interrupt",
              frame: {
                method: "item/completed",
                params: {
                  threadId: INTERRUPT_CHILD_NATIVE_THREAD,
                  turnId: INTERRUPT_CHILD_NATIVE_TURN,
                  item: {
                    type: "agentMessage",
                    id: "child-after-failed-cut-in",
                    phase: "commentary",
                    text: "CHILD_STILL_RUNNING_AFTER_FAILED_CUT_IN",
                  },
                },
              },
            },
          ],
        });
        const harness = yield* makeCodexReplayHarness(transcript, (event) => {
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === INTERRUPT_CHILD_COMMAND_ITEM &&
            event.turnItem.status === "running"
          )
            return Deferred.succeed(childRunning, undefined);
          if (
            event.type === "message.updated" &&
            event.message.text === "CHILD_STILL_RUNNING_AFTER_FAILED_CUT_IN"
          )
            return Deferred.succeed(childTail, undefined);
          return Effect.void;
        });
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-cut-in-child-failure"),
            text: INTERRUPT_PROMPT,
          }),
        );
        yield* Deferred.await(childRunning);
        const root = harness.events.find(
          (event) => event.type === "provider_turn.updated" && event.threadId === harness.threadId,
        );
        if (root?.type !== "provider_turn.updated")
          return assert.fail("root provider turn missing");
        const rejected = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: root.providerTurn.id,
            requestRuntimeRestart: true,
            replacementFollows: true,
          })
          .pipe(Effect.exit);
        assert.equal(rejected._tag, "Failure");
        yield* Deferred.await(childTail);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
        assert.lengthOf(harness.terminalEvents(), 0);
        const lastRoot = harness.events.findLast(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.id === root.providerTurn.id,
        );
        assert.equal(
          lastRoot?.type === "provider_turn.updated" && lastRoot.providerTurn.status,
          "running",
          "a retry and Stop must still find the old root while its child cancellation is unconfirmed",
        );
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect("holds the Codex root when retained terminal termination is unconfirmed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const commandRunning = yield* Deferred.make<void>();
        const transcript = makeCodexReplayTranscript({
          scenario: "codex-cut-in-retained-terminal-failure",
          entries: interruptTerminationFailureTranscript.entries.filter(
            (entry) => entry.type !== "runtime_exit",
          ),
        });
        const harness = yield* makeCodexReplayHarness(transcript, (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === INTERRUPT_COMMAND_ITEM &&
          event.turnItem.status === "running"
            ? Deferred.succeed(commandRunning, undefined)
            : Effect.void,
        );
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            attemptId: RunAttemptId.make("attempt-cut-in-retained-terminal-failure"),
            text: INTERRUPT_PROMPT,
          }),
        );
        yield* Deferred.await(commandRunning);
        const root = harness.events.find(
          (event) => event.type === "provider_turn.updated" && event.threadId === harness.threadId,
        );
        if (root?.type !== "provider_turn.updated")
          return assert.fail("root provider turn missing");
        const rejected = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: root.providerTurn.id,
            requestRuntimeRestart: true,
            replacementFollows: true,
          })
          .pipe(Effect.exit);
        assert.equal(rejected._tag, "Failure");
        const lastRoot = harness.events.findLast(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.id === root.providerTurn.id,
        );
        assert.equal(
          lastRoot?.type === "provider_turn.updated" && lastRoot.providerTurn.status,
          "running",
          "a native root end does not confirm that a retained terminal stopped",
        );
        assert.lengthOf(harness.terminalEvents(), 0);
        assert.isTrue(yield* harness.hasPendingBackgroundWork);
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  it.effect.each([
    // regression: #27773 a first-request 429 only notifies the reset-less premium limit
    {
      name: "first-request-reset",
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "newer-reset-during-read",
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "replacement",
      code: "usageLimitExceeded",
      notification: true,
      expectedClass: "provider_error",
    },
    {
      name: "late-reset",
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "matching-details",
      code: "usageLimitExceeded",
      notification: true,
      expectedClass: "usage_limit",
    },
    {
      name: "deferred-reset",
      code: "usageLimitExceeded",
      notification: false,
      expectedClass: "usage_limit",
    },
    { name: "retry", code: "usageLimitExceeded", notification: true, expectedClass: "usage_limit" },
    // A proxy such as CLIProxyAPI strips the snapshot, so only the error text carries the reset.
    {
      name: "message-reset",
      code: "usageLimitExceeded",
      message:
        "You’ve hit your usage limit. Visit https://chatgpt.com/codex/settings/usage to purchase more credits or try again at Nov 11th, 2033 3:37 PM.",
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "exhausted-429",
      code: "responseTooManyFailedAttempts",
      errorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 429 } },
      notification: false,
      expectedClass: "usage_limit",
    },
    {
      name: "exhausted-500",
      code: "responseTooManyFailedAttempts",
      errorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 500 } },
      notification: false,
      expectedClass: "provider_error",
    },
    ...([false, true] as const).map(
      (notification) =>
        ({
          name: `disconnected-${notification ? "notification" : "completion"}`,
          code: "responseStreamDisconnected",
          errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
          notification,
          expectedClass: "transport_error",
        }) as const,
    ),
    {
      name: "connection-failed",
      code: "responseStreamConnectionFailed",
      errorInfo: { responseStreamConnectionFailed: { httpStatusCode: null } },
      notification: false,
      expectedClass: "transport_error",
    },
    {
      name: "http-connection-failed",
      code: "httpConnectionFailed",
      errorInfo: { httpConnectionFailed: { httpStatusCode: null } },
      notification: false,
      expectedClass: "transport_error",
    },
    {
      name: "http-provider-failure",
      code: "httpConnectionFailed",
      errorInfo: { httpConnectionFailed: { httpStatusCode: 503 } },
      notification: false,
      // Fork: Codex network codes stay retryable transport errors for capacity recovery.
      expectedClass: "transport_error",
    },
    {
      name: "chatgpt-workspace-limit",
      code: "other",
      details: "subscription_sharing_workplace_individual_usage_limit_exceeded",
      notification: true,
      usedBefore: 100,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_workplace_individual_usage_limit_exceeded",
      expectedMessage: "workspace admin",
    },
    // regression: #25333 ChatGPT sharing limit prose classifies as a usage limit
    {
      name: "chatgpt-sharing-prose-retry",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: CHATGPT_SHARING_LIMIT_MESSAGE,
      notification: true,
      willRetry: true,
      usedBefore: 100,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "chatgpt-sharing-prose",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: CHATGPT_SHARING_LIMIT_MESSAGE,
      notification: false,
      resetAfter: true,
      expectedClass: "usage_limit",
      expectedCode: "subscription_sharing_usage_limit_exceeded",
      expectedMessage: "Usage settings",
    },
    {
      name: "invalid-encrypted-history",
      code: "other",
      message: JSON.stringify({
        error: {
          type: "invalid_request_error",
          code: "invalid_encrypted_content",
          message: "Encrypted content could not be decrypted or parsed.",
        },
        headers: { "x-codex-turn-state": "dummy-sensitive" },
        status: 400,
      }),
      notification: true,
      expectedClass: "provider_error",
      expectedCode: "invalid_encrypted_content",
      expectedMessage: "encrypted conversation history",
    },
    {
      name: "sharing-code-mention",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Transport unavailable; this is not subscription_sharing_usage_limit_exceeded.",
      notification: false,
      expectedClass: "transport_error",
    },
    {
      name: "terminal-disconnection",
      code: "responseStreamDisconnected",
      notification: false,
      terminalMessage: "Connection lost.",
      terminalErrorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      expectedClass: "transport_error",
    },
    {
      name: "sharing-code-mention-retry",
      code: "responseStreamDisconnected",
      errorInfo: { responseStreamDisconnected: { httpStatusCode: null } },
      message: "Transport unavailable; this is not subscription_sharing_usage_limit_exceeded.",
      notification: true,
      willRetry: true,
      expectedClass: "transport_error",
    },
    ...(
      [
        {
          name: "generic-disconnection",
          status: null,
          terminalMessage: "Connection lost.",
          expectedClass: "transport_error",
        },
        {
          name: "generic-replacement",
          status: null,
          terminalMessage: "A different failure.",
          expectedClass: "provider_error",
        },
        {
          name: "generic-http-status",
          status: 503,
          terminalMessage: "Connection lost.",
          expectedClass: "provider_error",
        },
        {
          name: "generic-truncated-replacement",
          status: null,
          details: `${"Connection lost. ".repeat(300)}Network cause.`,
          terminalMessage: `${"Connection lost. ".repeat(300)}Different cause.`,
          expectedClass: "provider_error",
        },
        {
          name: "generic-terminal-status",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseStreamDisconnected: { httpStatusCode: 503 } },
          // Fork: Codex network codes stay retryable transport errors for capacity recovery.
          expectedClass: "transport_error",
        },
        {
          name: "generic-exhaustion",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          completionErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          expectedClass: "transport_error",
        },
        {
          name: "generic-blank-details",
          status: null,
          details: " ",
          terminalMessage: "Provider stopped this request.",
          expectedClass: "transport_error",
        },
        {
          name: "generic-exhaustion-status",
          status: null,
          terminalMessage: "Connection lost.",
          terminalErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: 503 } },
          completionErrorInfo: { responseTooManyFailedAttempts: { httpStatusCode: null } },
          expectedClass: "provider_error",
        },
      ] as const
    ).map((scenario) => ({
      ...scenario,
      code: "responseStreamDisconnected" as const,
      errorInfo: { responseStreamDisconnected: { httpStatusCode: scenario.status } },
      notification: true,
      details: "details" in scenario ? scenario.details : "Connection lost.",
    })),
  ] as const)("classifies Codex terminal failures from $name evidence", (scenario) =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeThreadId = `native-limit-${scenario.name}`;
        const nativeTurnId = `turn-limit-${scenario.name}`;
        const message = "message" in scenario ? scenario.message : "Provider stopped this request.";
        const errorInfo = "errorInfo" in scenario ? scenario.errorInfo : scenario.code;
        const resetAt = "2033-05-19T07:20:00.000Z";
        const snapshot = {
          type: "emit_inbound" as const,
          label: "account/rateLimits/updated",
          frame: {
            method: "account/rateLimits/updated",
            params: {
              rateLimits: {
                limitId: "codex",
                primary: { usedPercent: 100, resetsAt: 2000100000, windowDurationMins: 300 },
              },
            },
          },
        };
        const readsReset =
          scenario.name === "first-request-reset" || scenario.name === "newer-reset-during-read";
        // Usage limits with no known reset read the account before publishing their terminal.
        const readsAccount =
          scenario.expectedClass === "usage_limit" &&
          !("expectedCode" in scenario) &&
          scenario.name !== "deferred-reset";
        const premium = {
          ...snapshot,
          frame: {
            method: "account/rateLimits/updated",
            params: { rateLimits: { limitId: "premium", primary: null, secondary: null } },
          },
        };
        const newerSnapshot = {
          ...snapshot,
          frame: {
            method: "account/rateLimits/updated",
            params: {
              rateLimits: {
                limitId: "codex",
                primary: { usedPercent: 100, resetsAt: 2000200000, windowDurationMins: 300 },
              },
            },
          },
        };
        const readRequest = {
          type: "expect_outbound" as const,
          label: "account/rateLimits/read",
          frame: { id: 4, method: "account/rateLimits/read", params: null },
        };
        const transcript = makeCodexReplayTranscript({
          scenario: `codex-limit-${scenario.name}`,
          entries: [
            ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Continue." }),
            ...("usedBefore" in scenario
              ? [
                  {
                    ...snapshot,
                    frame: {
                      method: "account/rateLimits/updated",
                      params: {
                        rateLimits: {
                          limitId: "codex",
                          primary: {
                            usedPercent: scenario.usedBefore,
                            resetsAt: 2000100000,
                            windowDurationMins: 300,
                          },
                        },
                      },
                    },
                  },
                ]
              : []),
            ...(readsReset ? [premium] : []),
            ...(scenario.name === "deferred-reset" ? [snapshot] : []),
            ...(scenario.name === "deferred-reset"
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "item/completed/subAgentActivity-started",
                    frame: {
                      method: "item/completed",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        item: {
                          type: "subAgentActivity",
                          id: "limit-child-spawn",
                          kind: "started",
                          agentThreadId: "native-limit-child",
                          agentPath: "/root/limit_child",
                        },
                      },
                    },
                  },
                  {
                    type: "emit_inbound" as const,
                    label: "turn/started/child",
                    frame: {
                      method: "turn/started",
                      params: {
                        threadId: "native-limit-child",
                        turn: makeCodexReplayTurn({
                          id: "limit-child-turn",
                          status: "inProgress",
                        }),
                      },
                    },
                  },
                ]
              : []),
            ...(scenario.notification
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "error",
                    frame: {
                      method: "error",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        willRetry:
                          scenario.name === "retry" ||
                          "willRetry" in scenario ||
                          "terminalMessage" in scenario,
                        error: {
                          message,
                          codexErrorInfo: errorInfo,
                          additionalDetails:
                            "details" in scenario
                              ? scenario.details
                              : scenario.name === "matching-details"
                                ? "Detailed provider allowance explanation."
                                : null,
                        },
                      },
                    },
                  },
                ]
              : []),
            ...("terminalMessage" in scenario
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "error/terminal",
                    frame: {
                      method: "error",
                      params: {
                        threadId: nativeThreadId,
                        turnId: nativeTurnId,
                        willRetry: false,
                        error: {
                          message: scenario.terminalMessage,
                          codexErrorInfo:
                            "terminalErrorInfo" in scenario ? scenario.terminalErrorInfo : "other",
                        },
                      },
                    },
                  },
                ]
              : []),
            {
              type: "emit_inbound",
              label: "turn/completed",
              frame: {
                method: "turn/completed",
                params: {
                  threadId: nativeThreadId,
                  turn: {
                    ...makeCodexReplayTurn({ id: nativeTurnId, status: "failed" }),
                    error: {
                      message:
                        "terminalMessage" in scenario
                          ? scenario.terminalMessage
                          : scenario.name === "replacement"
                            ? "A different failure."
                            : message,
                      ...("terminalMessage" in scenario
                        ? {
                            codexErrorInfo:
                              "completionErrorInfo" in scenario
                                ? scenario.completionErrorInfo
                                : "other",
                          }
                        : scenario.notification &&
                            scenario.name !== "matching-details" &&
                            !("details" in scenario)
                          ? {}
                          : { codexErrorInfo: errorInfo }),
                    },
                  },
                },
              },
            },
            ...(readsAccount ? [readRequest] : []),
            ...(scenario.name === "newer-reset-during-read" ? [newerSnapshot] : []),
            ...(readsReset
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "account/rateLimits/read",
                    frame: {
                      id: 4,
                      result: {
                        ...premium.frame.params,
                        rateLimitsByLimitId: { codex: snapshot.frame.params.rateLimits },
                      },
                    },
                  },
                ]
              : []),
            ...(readsAccount && !readsReset
              ? [
                  {
                    type: "emit_inbound" as const,
                    label: "account/rateLimits/read",
                    frame: { id: 4, error: { code: -32600, message: "Not signed in." } },
                  },
                ]
              : []),
            ...(scenario.name === "late-reset"
              ? [{ ...snapshot, label: "account/rateLimits/updated/late" }]
              : []),
            ...("resetAfter" in scenario ? [snapshot] : []),
            ...(scenario.name === "deferred-reset"
              ? [
                  {
                    ...snapshot,
                    frame: {
                      method: "account/rateLimits/updated",
                      params: {
                        rateLimits: {
                          limitId: "codex",
                          primary: {
                            usedPercent: 100,
                            resetsAt: 2000200000,
                            windowDurationMins: 300,
                          },
                        },
                      },
                    },
                  },
                  {
                    type: "emit_inbound" as const,
                    label: "turn/completed/child",
                    frame: {
                      method: "turn/completed",
                      params: {
                        threadId: "native-limit-child",
                        turn: makeCodexReplayTurn({
                          id: "limit-child-turn",
                          status: "completed",
                        }),
                      },
                    },
                  },
                ]
              : []),
          ],
        });
        const resetReceipt = yield* Deferred.make<void>();
        const snapshotReceipt = yield* Deferred.make<void>();
        const terminalReceipt = yield* Deferred.make<void>();
        const harness = yield* makeCodexReplayHarness(
          transcript,
          (event) =>
            event.type === "turn.terminal"
              ? Deferred.succeed(terminalReceipt, undefined)
              : event.type === "turn_item.updated" &&
                  event.turnItem.type === "error" &&
                  event.turnItem.failure.resetAt === resetAt
                ? Deferred.succeed(resetReceipt, undefined)
                : Effect.void,
          undefined,
          undefined,
          // The late reset must land after the terminal its failed read released.
          (entry) =>
            entry.label === "account/rateLimits/updated/late"
              ? Deferred.await(terminalReceipt)
              : Effect.void,
          () => Deferred.succeed(snapshotReceipt, undefined),
        );
        yield* harness.runtime.startTurn(
          makeCodexTestTurnInput({
            threadId: harness.threadId,
            providerThread: harness.providerThread,
            now: yield* DateTime.now,
            text: "Continue.",
            attemptId: RunAttemptId.make(`attempt-limit-${scenario.name}`),
          }),
        );
        yield* harness.firstTerminal;
        const terminal = harness.terminalEvents()[0];
        assert.equal(terminal?.status, "failed");
        if (terminal?.status !== "failed") return;
        assert.equal(terminal.failure.class, scenario.expectedClass);
        assert.notInclude(terminal.failure.message, "dummy-sensitive");
        assert.equal(terminal.threadDisposition, "reusable");
        if (scenario.name === "message-reset")
          assert.equal(
            terminal.failure.resetAt,
            DateTime.formatIso(
              DateTime.makeZonedUnsafe(
                { year: 2033, month: 11, day: 11, hour: 15, minute: 38 },
                { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
              ),
            ),
          );
        if (scenario.name === "deferred-reset" || scenario.name === "first-request-reset")
          assert.equal(terminal.failure.resetAt, resetAt);
        if (scenario.name === "newer-reset-during-read")
          assert.equal(terminal.failure.resetAt, "2033-05-20T11:06:40.000Z");
        if (scenario.name === "matching-details")
          assert.equal(terminal.failure.message, "Detailed provider allowance explanation.");
        if ("resetAfter" in scenario) {
          yield* Deferred.await(snapshotReceipt);
          assert.isFalse(
            harness.events.some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "error" &&
                event.turnItem.failure.resetAt != null,
            ),
          );
        }
        if (scenario.name === "late-reset") {
          yield* Deferred.await(resetReceipt);
          const item = harness.events.find(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "error" &&
              event.turnItem.failure.resetAt === resetAt,
          );
          assert.isDefined(item);
        }
        if (scenario.name === "retry" || "willRetry" in scenario)
          assert.equal(terminal.retry?.attempt, 1);
        if ("expectedCode" in scenario && "expectedMessage" in scenario) {
          assert.equal(terminal.failure.code, scenario.expectedCode);
          assert.include(terminal.failure.message, scenario.expectedMessage);
          assert.equal(terminal.failure.resetAt, null);
        }
      }).pipe(Effect.provide(layerAdapterTest)),
    ),
  );

  // regression: #17501 Codex 429 retry exhaustion classifies as a usage limit
  it.effect.each([
    {
      code: "responseTooManyFailedAttempts",
      notificationStatus: 500,
      completionStatus: 429,
      willRetry: false,
      expectedClass: "usage_limit",
    },
    {
      code: "responseTooManyFailedAttempts",
      notificationStatus: 429,
      completionStatus: null,
      willRetry: false,
      expectedClass: "usage_limit",
    },
    {
      code: "responseStreamDisconnected",
      notificationStatus: null,
      completionStatus: 503,
      willRetry: false,
      expectedClass: "transport_error",
    },
    {
      code: "responseStreamDisconnected",
      notificationStatus: null,
      completionStatus: 503,
      willRetry: true,
      expectedClass: "transport_error",
    },
  ] as const)(
    "honors $code completion HTTP status from $notificationStatus to $completionStatus (retry: $willRetry)",
    ({ code, notificationStatus, completionStatus, expectedClass, willRetry }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const name = `${code}-${notificationStatus}-${completionStatus}-${willRetry}`;
          const nativeThreadId = `native-exhaustion-status-${name}`;
          const nativeTurnId = `turn-exhaustion-status-${name}`;
          const message = "Provider stopped this request.";
          const additionalDetails = "Detailed notification evidence.";
          const transcript = makeCodexReplayTranscript({
            scenario: `codex-exhaustion-status-${name}`,
            entries: [
              ...codexReplayPreamble({ nativeThreadId, nativeTurnId, prompt: "Continue." }),
              {
                type: "emit_inbound",
                label: "error",
                frame: {
                  method: "error",
                  params: {
                    threadId: nativeThreadId,
                    turnId: nativeTurnId,
                    willRetry,
                    error: {
                      message,
                      codexErrorInfo: {
                        [code]: { httpStatusCode: notificationStatus },
                      },
                      additionalDetails,
                    },
                  },
                },
              },
              {
                type: "emit_inbound",
                label: "turn/completed",
                frame: {
                  method: "turn/completed",
                  params: {
                    threadId: nativeThreadId,
                    turn: {
                      ...makeCodexReplayTurn({ id: nativeTurnId, status: "failed" }),
                      error: {
                        message,
                        codexErrorInfo: {
                          [code]: { httpStatusCode: completionStatus },
                        },
                      },
                    },
                  },
                },
              },
            ],
          });
          const harness = yield* makeCodexReplayHarness(transcript);
          yield* harness.runtime.startTurn(
            makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now: yield* DateTime.now,
              text: "Continue.",
              attemptId: RunAttemptId.make(`attempt-exhaustion-status-${name}`),
            }),
          );
          yield* harness.firstTerminal;
          const terminal = harness.terminalEvents()[0];
          assert.equal(terminal?.status, "failed");
          if (terminal?.status !== "failed") return;
          assert.equal(terminal.failure.class, expectedClass);
          assert.equal(terminal.failure.code, code);
          assert.equal(terminal.threadDisposition, "reusable");
          const notificationClass =
            code === "responseTooManyFailedAttempts"
              ? notificationStatus === 429
                ? "usage_limit"
                : "provider_error"
              : notificationStatus === null
                ? "transport_error"
                : "provider_error";
          // Fork: shared failure parsing widens Codex network codes to transport after the
          // adapter picks the message from its own status-based class.
          const adapterClass =
            code === "responseTooManyFailedAttempts"
              ? expectedClass
              : completionStatus === null
                ? notificationClass
                : "provider_error";
          assert.equal(
            terminal.failure.message,
            adapterClass === notificationClass ? additionalDetails : message,
          );
          if (willRetry) assert.equal(terminal.retry?.attempt, 1);
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  const RESUME_SCENARIO = "codex-resume-subagent";

  const RESUME_NATIVE_THREAD = "native-codex-resume-thread";

  const RESUME_NATIVE_TURN = "native-codex-resume-root-turn";

  const RESUME_CHILD_THREAD = "native-codex-resume-child-thread";

  const RESUME_CHILD_TURN_1 = "native-codex-resume-child-turn-1";

  const RESUME_CHILD_TURN_2 = "native-codex-resume-child-turn-2";

  const RESUME_PROMPT = "Spawn a sub-agent, nudge it, and reply NUDGED.";

  const childAgentMessage = (input: {
    readonly id: string;
    readonly text: string;
    readonly turnId: string;
    readonly completedAtMs: number;
    readonly afterMs?: number;
    readonly omitPhase?: boolean;
  }): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `item/completed/${input.id}`,
    ...(input.afterMs === undefined ? {} : { afterMs: input.afterMs }),
    frame: {
      method: "item/completed",
      params: {
        item: {
          type: "agentMessage",
          id: input.id,
          text: input.text,
          ...(input.omitPhase ? {} : { phase: "final_answer" as const }),
          memoryCitation: null,
        },
        threadId: RESUME_CHILD_THREAD,
        turnId: input.turnId,
        completedAtMs: input.completedAtMs,
      },
    },
  });

  const childTurnStarted = (
    turnId: string,
    afterMs?: number,
  ): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `turn/started/${turnId}`,
    ...(afterMs === undefined ? {} : { afterMs }),
    frame: {
      method: "turn/started",
      params: {
        threadId: RESUME_CHILD_THREAD,
        turn: {
          ...makeCodexReplayTurn({ id: turnId, status: "inProgress" }),
          startedAt: turnId === RESUME_CHILD_TURN_2 ? 1782622470 : 1782622440,
        },
      },
    },
  });

  const childTurnCompleted = (
    turnId: string,
    afterMs?: number,
  ): CodexReplay.CodexAppServerReplayEntry => ({
    type: "emit_inbound",
    label: `turn/completed/${turnId}`,
    ...(afterMs === undefined ? {} : { afterMs }),
    frame: {
      method: "turn/completed",
      params: {
        threadId: RESUME_CHILD_THREAD,
        turn: makeCodexReplayTurn({ id: turnId, status: "completed" }),
      },
    },
  });

  const resumeSubagentTranscript = makeCodexReplayTranscript({
    scenario: RESUME_SCENARIO,
    entries: [
      ...codexReplayPreamble({
        nativeThreadId: RESUME_NATIVE_THREAD,
        nativeTurnId: RESUME_NATIVE_TURN,
        prompt: RESUME_PROMPT,
      }),
      {
        type: "emit_inbound",
        label: "item/completed/subAgentActivity-started",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "subAgentActivity",
              id: "call-codex-resume-spawn",
              kind: "started",
              agentThreadId: RESUME_CHILD_THREAD,
              agentPath: "/root/resume_agent",
            },
            threadId: RESUME_NATIVE_THREAD,
            turnId: RESUME_NATIVE_TURN,
            completedAtMs: 1782622441000,
          },
        },
      },
      childTurnStarted(RESUME_CHILD_TURN_1),
      childAgentMessage({
        id: "child-first-answer",
        text: "CODEX_FIRST_DONE",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442000,
      }),
      childAgentMessage({
        id: "child-first-answer-empty",
        text: "",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442001,
        omitPhase: true,
      }),
      childAgentMessage({
        id: "child-first-answer-duplicate",
        text: "CODEX_FIRST_DONE",
        turnId: RESUME_CHILD_TURN_1,
        completedAtMs: 1782622442002,
      }),
      childTurnCompleted(RESUME_CHILD_TURN_1, 100),
      {
        type: "emit_inbound",
        label: "item/completed/root-answer",
        frame: {
          method: "item/completed",
          params: {
            item: {
              type: "agentMessage",
              id: "root-answer-resume",
              text: "NUDGED",
              phase: "final_answer",
              memoryCitation: null,
            },
            threadId: RESUME_NATIVE_THREAD,
            turnId: RESUME_NATIVE_TURN,
            completedAtMs: 1782622443000,
          },
        },
      },
      {
        type: "emit_inbound",
        label: "turn/completed/root",
        frame: {
          method: "turn/completed",
          params: {
            threadId: RESUME_NATIVE_THREAD,
            turn: makeCodexReplayTurn({ id: RESUME_NATIVE_TURN, status: "completed" }),
          },
        },
      },
      childTurnStarted(RESUME_CHILD_TURN_2, 30_000),
      childAgentMessage({
        id: "child-resume-answer",
        text: "CODEX_RESUME_DONE",
        turnId: RESUME_CHILD_TURN_2,
        completedAtMs: 1782622480000,
        afterMs: 30_000,
      }),
      childTurnCompleted(RESUME_CHILD_TURN_2),
    ],
  });

  const codexReplayThreadResult = (input: {
    readonly nativeThreadId: string;
    readonly forkedFromId: string | null;
  }) => ({
    thread: {
      id: input.nativeThreadId,
      sessionId: input.nativeThreadId,
      forkedFromId: input.forkedFromId,
      preview: "",
      ephemeral: false,
      modelProvider: "openai",
      createdAt: 1782622440,
      updatedAt: 1782622440,
      status: { type: "idle" },
      path: `/tmp/${input.nativeThreadId}.jsonl`,
      cwd: "/workspace",
      cliVersion: "0.144.0",
      source: "vscode",
      threadSource: null,
      agentNickname: null,
      agentRole: null,
      gitInfo: null,
      name: null,
      turns: [],
    },
    model: "gpt-5.4",
    modelProvider: "openai",
    serviceTier: null,
    cwd: "/workspace",
    instructionSources: [],
    approvalPolicy: "on-request",
    approvalsReviewer: "user",
    sandbox: { type: "workspaceWrite", writableRoots: [], networkAccess: false },
    reasoningEffort: "medium",
  });

  const errorCauseChainText = (error: unknown): string =>
    error instanceof Error ? `${error.message} ${errorCauseChainText(error.cause)}` : String(error);

  it.effect.each(["existing", "managed"] as const)(
    "opens bare fork and resumed processes against the persisted native home owner: %s",
    (setupMode) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const serverConfig = yield* ProviderReplayHarness.makeReplayServerConfig(
          `bare-owner-${setupMode}`,
        );
        const sourceHome = yield* fs.makeTempDirectoryScoped();
        yield* fs.writeFileString(`${sourceHome}/auth.json`, "FAKE_TEST_CREDENTIAL");
        const settings = yield* decodeCodexSettings({
          setupMode,
          homePath: sourceHome,
        });
        const ownerId = ThreadId.make("bare-codex-owner");
        const forkId = ThreadId.make("bare-codex-fork");
        const chainId = ThreadId.make("bare-codex-fork-chain");
        const runtimePolicy = {
          ...CODEX_TEST_RUNTIME_POLICY,
          bare: { additions: [], nativeHomeOwnerThreadId: ownerId },
        };
        const home = `${serverConfig.stateDir}/bare/codex/codex/thread-9727934f3f9d2c89a76c8041c6b7e4b410f8345c0129f2185936004ea4316c9f`;
        const sourceNativeId = "native-bare-source";
        const forkNativeId = "native-bare-fork";
        const chainNativeId = "native-bare-fork-chain";
        const handshake = codexReplayPreamble({
          nativeThreadId: "unused",
          nativeTurnId: "unused",
          prompt: "unused",
        }).slice(0, 3);
        const nativeFork = (
          source: string,
          target: string,
          appThreadId: ThreadId,
        ): Array<CodexReplay.CodexAppServerReplayEntry> => [
          ...handshake,
          {
            type: "expect_outbound",
            frame: {
              id: 2,
              method: "thread/fork",
              params: {
                threadId: source,
                ...CodexAdapter.codexThreadRuntimeParams({
                  threadId: appThreadId,
                  mcpSession: undefined,
                  backgroundCompaction: false,
                  lateBackgroundCompaction: false,
                  mcpToolRefresh: false,
                  modelSelection: CODEX_TEST_MODEL_SELECTION,
                  runtimePolicy,
                }),
                excludeTurns: true,
              },
            },
          },
          {
            type: "emit_inbound",
            frame: {
              id: 2,
              result: codexReplayThreadResult({ nativeThreadId: target, forkedFromId: source }),
            },
          },
        ];
        const transcripts = new Map<string, ReadonlyArray<CodexReplay.CodexAppServerReplayEntry>>([
          ["source", []],
          [
            "fork",
            [
              ...nativeFork(sourceNativeId, forkNativeId, forkId),
              {
                type: "expect_outbound",
                frame: {
                  id: 3,
                  method: "mcpServerStatus/list",
                  params: { threadId: forkNativeId },
                },
              },
              { type: "emit_inbound", frame: { id: 3, result: { data: [], nextCursor: null } } },
              {
                type: "expect_outbound",
                frame: { id: 4, method: "skills/list", params: { cwds: ["/workspace"] } },
              },
              { type: "emit_inbound", frame: { id: 4, result: { data: [] } } },
            ],
          ],
          [
            "reopened",
            [
              ...handshake,
              {
                type: "expect_outbound",
                frame: {
                  id: 2,
                  method: "thread/resume",
                  params: {
                    threadId: forkNativeId,
                    excludeTurns: true,
                    ...CodexAdapter.codexThreadRuntimeParams({
                      threadId: forkId,
                      mcpSession: undefined,
                      backgroundCompaction: false,
                      lateBackgroundCompaction: false,
                      mcpToolRefresh: false,
                      modelSelection: CODEX_TEST_MODEL_SELECTION,
                      runtimePolicy,
                    }),
                  },
                },
              },
              {
                type: "emit_inbound",
                frame: { id: 2, result: { thread: { id: forkNativeId, updatedAt: 1782622440 } } },
              },
            ],
          ],
          ["chain", nativeFork(forkNativeId, chainNativeId, chainId)],
        ]);
        const opened: Array<
          Parameters<CodexAdapterSupport.CodexAppServerClientFactoryShape["open"]>[0]
        > = [];
        const adapter = yield* CodexAdapter.makeCodexAdapter({
          instanceId: CODEX_TEST_MODEL_SELECTION.instanceId,
          sampleUsage: { record: () => Effect.void },
          settings,
          environment: setupMode === "managed" ? { ACCESS_TOKEN: "FAKE_MANAGED_TOKEN" } : {},
          fileSystem: fs,
          digest: yield* Digest.Digest,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          serverConfig,
          clientFactory: {
            open: (launch) => {
              opened.push(launch);
              const entries = transcripts.get(launch.providerSessionId);
              if (entries === undefined) return Effect.die("Unexpected app-server process");
              return Layer.build(
                CodexReplay.layerReplay(
                  makeCodexReplayTranscript({
                    scenario: `bare-${launch.providerSessionId}`,
                    entries: withConfigReadBeforeTurnStart(entries),
                  }),
                ),
              ).pipe(
                Effect.flatMap((context) =>
                  Effect.service(CodexClient.CodexAppServerClient).pipe(Effect.provide(context)),
                ),
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterOpenSessionError({
                      driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
                      providerSessionId: launch.providerSessionId,
                      cause,
                    }),
                ),
              );
            },
          },
        });
        const open = (threadId: ThreadId, id: string, initialNativeThreadId?: string) =>
          adapter.openSession({
            threadId,
            providerSessionId: ProviderSessionId.make(id),
            modelSelection: CODEX_TEST_MODEL_SELECTION,
            runtimePolicy,
            ...(initialNativeThreadId === undefined ? {} : { initialNativeThreadId }),
          });
        yield* open(ownerId, "source");
        const now = yield* DateTime.now;
        const source: OrchestrationV2ProviderThread = {
          id: ProviderThreadId.make("bare-source-provider-thread"),
          driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
          providerInstanceId: CODEX_TEST_MODEL_SELECTION.instanceId,
          providerSessionId: ProviderSessionId.make("source"),
          appThreadId: ownerId,
          ownerNodeId: null,
          nativeThreadRef: {
            driver: CodexAdapterSupport.CODEX_DRIVER_KIND,
            nativeId: sourceNativeId,
            strength: "strong",
          },
          nativeConversationHeadRef: null,
          status: "idle",
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        };
        const forkRuntime = yield* open(forkId, "fork");
        const forked = yield* forkRuntime.forkThread({
          sourceProviderThread: source,
          targetThreadId: forkId,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy,
        });
        assert.equal(forked.nativeThreadRef?.nativeId, forkNativeId);
        assert.equal(forked.providerSessionId, ProviderSessionId.make("fork"));
        const getBareReceipt = forkRuntime.getBareReceipt;
        if (getBareReceipt === undefined) throw new Error("Bare Codex session has no receipt.");
        const receipt = yield* getBareReceipt(forked);
        assert.deepEqual(receipt.nativeRecord, {
          harness: "codex",
          root: `${home}/sessions`,
          sessionId: forkNativeId,
        });
        const reopened = yield* open(forkId, "reopened", forkNativeId);
        const resumed = yield* reopened.resumeThread({
          threadId: forkId,
          providerThread: forked,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy,
        });
        assert.equal(resumed.nativeThreadRef?.nativeId, forkNativeId);
        const chained = yield* (yield* open(chainId, "chain")).forkThread({
          sourceProviderThread: resumed,
          targetThreadId: chainId,
          modelSelection: CODEX_TEST_MODEL_SELECTION,
          runtimePolicy,
        });
        assert.equal(chained.nativeThreadRef?.nativeId, chainNativeId);
        assert.lengthOf(opened, 4);
        assert.deepEqual(
          opened.map((launch) => launch.threadId),
          [ownerId, forkId, forkId, chainId],
        );
        for (const launch of opened) {
          assert.equal(launch.settings.homePath, home);
          assert.equal(launch.environment.CODEX_HOME, home);
        }
        yield* fs.rename(home, `${home}-removed`);
        const missing = yield* open(forkId, "must-not-spawn", forkNativeId).pipe(Effect.flip);
        assert.include(errorCauseChainText(missing), "native home is missing");
        const missingSource = yield* open(ownerId, "must-not-spawn", sourceNativeId).pipe(
          Effect.flip,
        );
        assert.include(errorCauseChainText(missingSource), "native home is missing");
        assert.lengthOf(opened, 4);
        assert.isFalse(yield* fs.exists(home));
        assert.deepEqual(yield* fs.readDirectory(`${serverConfig.stateDir}/bare/codex/codex`), [
          "thread-9727934f3f9d2c89a76c8041c6b7e4b410f8345c0129f2185936004ea4316c9f-removed",
        ]);
      }).pipe(Effect.provide(layerAdapterTest)),
  );

  it.effect.each([false, true])(
    "rejects duplicate child starts across A/B parent runs and requires an exact resume call (observed=$0)",
    (observedResume) =>
      Effect.scoped(
        Effect.gen(function* () {
          const firstDone = yield* Deferred.make<void>();
          const resumed = yield* Deferred.make<void>();
          const secondTurn = "native-parent-resume-turn";
          const secondPrompt = "Resume the child.";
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
          const entries = [...resumeSubagentTranscript.entries];
          const resumeIndex = entries.findIndex(
            (e) => e.type === "emit_inbound" && e.label === `turn/started/${RESUME_CHILD_TURN_2}`,
          );
          const suffix = entries.splice(resumeIndex);
          for (const entry of codexReplayPreamble({
            nativeThreadId: RESUME_NATIVE_THREAD,
            nativeTurnId: secondTurn,
            prompt: secondPrompt,
          }).slice(-3)) {
            entries.push(
              entry.type === "expect_outbound" || entry.type === "emit_inbound"
                ? {
                    ...entry,
                    frame:
                      Predicate.isObject(entry.frame) && "id" in entry.frame
                        ? { ...entry.frame, id: 4 }
                        : entry.frame,
                  }
                : entry,
            );
          }
          if (observedResume)
            entries.push({
              type: "emit_inbound",
              label: "exact-resume-call-b",
              frame: {
                method: "item/completed",
                params: {
                  threadId: RESUME_NATIVE_THREAD,
                  turnId: secondTurn,
                  item: {
                    type: "collabAgentToolCall",
                    id: "native-resume-call-b",
                    tool: "sendInput",
                    status: "completed",
                    senderThreadId: RESUME_NATIVE_THREAD,
                    receiverThreadIds: [RESUME_CHILD_THREAD],
                    agentsStates: { [RESUME_CHILD_THREAD]: { status: "running", message: null } },
                  },
                },
              },
            });
          entries.push(childTurnStarted(RESUME_CHILD_TURN_1));
          entries.push(...suffix);
          const harness = yield* makeCodexReplayHarness(
            makeCodexReplayTranscript({
              scenario: "codex-cross-run-resume",
              entries,
            }),
            (event) =>
              event.type === "turn.terminal"
                ? Deferred.succeed(firstDone, undefined)
                : event.type === "subagent.updated" &&
                    event.subagent.runId === "run-cross-run-second"
                  ? Deferred.succeed(resumed, undefined)
                  : Effect.void,
          );
          const now = yield* DateTime.now;
          yield* harness.runtime.startTurn({
            ...makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("cross-run-first"),
              text: RESUME_PROMPT,
            }),
            purpose: purposeA,
          });
          yield* TestClock.adjust("100 millis");
          yield* Deferred.await(firstDone);
          yield* harness.runtime.startTurn({
            ...makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("cross-run-second"),
              text: secondPrompt,
            }),
            runOrdinal: 2,
            providerTurnOrdinal: 2,
            purpose: purposeB,
          });
          yield* TestClock.adjust("30 seconds");
          yield* Deferred.await(resumed);
          const row = harness
            .subagentUpdates()
            .find((e) => e.subagent.runId === "run-cross-run-second")?.subagent;
          assert.equal(row?.status, "running");
          assert.equal(row?.parentNodeId, "node-cross-run-second");
          assert.isNull(row?.completedAt);
          assert.isNotNull(row?.startedAt);
          assert.equal(DateTime.toEpochMillis(row!.startedAt!), 1782622470000);
          assert.deepEqual(row?.nativeSegments?.[0]?.purpose.scope, purposeA.scope);
          assert.deepEqual(row?.nativeSegments?.[0]?.boundary, {
            state: "native_turns",
            nativeTurnIds: [RESUME_CHILD_TURN_1],
          });
          assert.equal(row?.nativeSegments?.length, observedResume ? 2 : 1);
          if (observedResume) {
            assert.deepEqual(row?.nativeSegments?.[1]?.purpose.scope, purposeB.scope);
            assert.deepEqual(row?.nativeSegments?.[1]?.source, {
              type: "app_run",
              threadId: harness.threadId,
              runId: RunId.make("run-cross-run-second"),
            });
            assert.equal(row?.nativeSegments?.[1]?.boundary.state, "unresolved");
            assert.equal(row?.nativeSegments?.[1]?.usageFinality, "unreconciled");
          }
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );

  it.effect(
    "projects a post-settle background command completion and requests a continuation",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const backgroundEnded = yield* Deferred.make<void>();
          const backgroundDropped = yield* Deferred.make<void>();
          const harness = yield* makeCodexReplayHarness(
            {
              ...backgroundExecTranscript,
              entries: [
                ...backgroundExecTranscript.entries.slice(0, -1),
                ...backgroundTerminalLive(4),
                backgroundExecTranscript.entries.at(-1)!,
              ],
            },
            (event) =>
              Effect.gen(function* () {
                if (event.type !== "provider_thread.updated") return;
                for (const operation of event.providerThread.nativeOperations ?? []) {
                  if (operation.nativeOperationId !== BG_COMMAND_ITEM) continue;
                  if (operation.status === "ended")
                    yield* Deferred.succeed(backgroundEnded, undefined);
                  if (operation.wakeDispositions.includes("dropped_disabled"))
                    yield* Deferred.succeed(backgroundDropped, undefined);
                }
              }),
          );
          const now = yield* DateTime.now;

          const turnInput: ProviderAdapter.ProviderAdapterTurnInput = {
            ...makeCodexTestTurnInput({
              threadId: harness.threadId,
              providerThread: harness.providerThread,
              now,
              attemptId: RunAttemptId.make("attempt-codex-bg-wake"),
              text: BG_PROMPT,
            }),
            purpose: {
              version: 1,
              scope: {
                type: "single",
                reference: {
                  host: "github.com",
                  repository: "acme/work",
                  kind: "issue",
                  number: 1,
                },
              },
              provenance: { type: "declared" },
            },
          };
          yield* harness.runtime.startTurn(turnInput);
          yield* harness.until(() => harness.terminalEvents().length === 1);
          assert.equal(harness.terminalEvents()[0]?.status, "completed");
          assert.isTrue(yield* harness.hasPendingBackgroundWork);
          assert.isTrue(
            yield* harness.runtime.hasPendingBackgroundWorkForThread!(harness.providerThread),
          );
          assert.lengthOf(harness.continuationRequests, 0);
          const terminalIndex = harness.events.findIndex((event) => event.type === "turn.terminal");

          yield* TestClock.adjust("30 seconds");
          yield* harness.until(() => harness.continuationRequests.length === 1);
          yield* Deferred.await(backgroundEnded);
          const request = harness.continuationRequests[0];
          const operation = harness.events
            .flatMap((event) =>
              event.type === "provider_thread.updated"
                ? (event.providerThread.nativeOperations ?? [])
                : [],
            )
            .findLast(
              (operation) =>
                operation.nativeOperationId === BG_COMMAND_ITEM && operation.status === "ended",
            );
          if (operation === undefined) return yield* Effect.die("Missing ended native operation.");
          assert.deepEqual(operation?.source, {
            type: "app_run",
            threadId: harness.threadId,
            runId: turnInput.runId,
          });
          assert.deepEqual(operation?.purpose, turnInput.purpose);
          assert.deepEqual(operation?.boundary, {
            state: "native_turns",
            nativeTurnIds: [BG_NATIVE_TURN],
          });
          assert.equal(operation?.status, "ended");
          assert.equal(operation?.usageFinality, "unreconciled");
          assert.deepEqual(operation.noticeIds, [BG_COMMAND_ITEM]);
          assert.deepEqual(request?.nativeCauses, [
            { operationId: operation.id, purpose: operation.purpose },
          ]);
          if (request?.recordDisposition === undefined)
            return yield* Effect.die("Missing native continuation disposition recorder.");
          yield* request.recordDisposition("dropped_disabled");
          yield* Deferred.await(backgroundDropped);
          assert.isTrue(
            harness.events.some(
              (event) =>
                event.type === "provider_thread.updated" &&
                event.providerThread.nativeOperations?.some(
                  (record) =>
                    record.id === operation.id &&
                    record.wakeDispositions.includes("dropped_disabled") &&
                    record.purpose.scope.type === "single" &&
                    record.purpose.scope.reference.number === 1,
                ),
            ),
          );
          assert.equal(request?.threadId, harness.threadId);
          assert.equal(request?.providerThreadId, harness.providerThread.id);
          assert.equal(request?.driver, CodexAdapterSupport.CODEX_DRIVER_KIND);
          assert.deepEqual(request?.notification, {
            source: { kind: "command", commandCount: 1 },
            outcome: "completed",
            summary: `Command "${BG_COMMAND}" finished (exit 0)`,
            detail: BG_COMMAND,
          });
          assert.equal(
            request?.detail,
            `Background command completed (exit 0): ${BG_COMMAND}\n\n` +
              "Output tail:\nCODEX_BG_WAKE_DONE",
          );

          const lateCommandUpdateIndex = () =>
            harness.events.findIndex(
              (event, index) =>
                index > terminalIndex &&
                event.type === "turn_item.updated" &&
                event.turnItem.type === "command_execution" &&
                event.turnItem.status === "completed" &&
                event.turnItem.output === "CODEX_BG_WAKE_DONE\n" &&
                event.turnItem.exitCode === 0,
            );
          yield* harness.until(() => lateCommandUpdateIndex() > terminalIndex);
          assert.lengthOf(harness.terminalEvents(), 1);
          assert.isFalse(yield* harness.hasPendingBackgroundWork);
        }).pipe(Effect.provide(layerAdapterTest)),
      ),
  );
});
// These schedules run the production adapter and serial stdio client. Only the
// external app-server is replaced; requests and native notifications are gated.
describe("CodexAdapter cut-in cohort", () => {
  type Event = ProviderAdapter.ProviderAdapterEvent;

  type NativeRequest = {
    readonly id: string | number;
    readonly method: string;
    readonly params: Record<string, unknown>;
  };

  const decodeRecord = Schema.decodeUnknownSync(Schema.Record(Schema.String, Schema.Unknown));

  const nativeThreadId = "r7-root";

  const rootTurnId = "r7-root-turn";

  const childThreadId = "r7-child";

  const childTurnId = "r7-child-turn";

  const layers = layerAdapterTest;

  const goal = (status: string) => ({
    threadId: nativeThreadId,
    objective: "Ship",
    status,
    tokenBudget: null,
    tokensUsed: 10,
    timeUsedSeconds: 3,
    createdAt: 1782622440,
    updatedAt: 1782622450,
  });

  const command = (id: string, processId: string, completed = false) => ({
    type: "commandExecution",
    id,
    command: `run ${id}`,
    cwd: "/workspace",
    processId,
    source: "unifiedExecStartup",
    status: completed ? "completed" : "inProgress",
    commandActions: [],
    aggregatedOutput: completed ? "REAL_NATIVE_OUTPUT" : "PARTIAL_NATIVE_OUTPUT",
    exitCode: completed ? 0 : null,
    durationMs: null,
  });

  const makeBoundary = Effect.fnUntraced(function* (
    options: {
      readonly interruptCleanup?: Effect.Effect<void>;
      readonly holdGoalActivation?: boolean;
    } = {},
  ) {
    const inbound = yield* Queue.unbounded<Uint8Array>();
    const controls = new Map<string, Queue.Queue<NativeRequest>>();
    for (const method of [
      "turn/interrupt",
      "turn/steer",
      "thread/backgroundTerminals/terminate",
      "thread/goal/set",
    ])
      controls.set(method, yield* Queue.unbounded<NativeRequest>());
    const requests: NativeRequest[] = [];
    const responses: Record<string, unknown>[] = [];
    const responseObserved = yield* Deferred.make<void>();
    const readerBarriers = new Map<number, Deferred.Deferred<void>>();
    let barrierOrdinal = 0;
    const emit = (frame: unknown) =>
      Queue.offer(inbound, new TextEncoder().encode(`${encodeUnknownJson(frame)}\n`)).pipe(
        Effect.asVoid,
      );
    // Terminals Codex would list as live: commands started and not yet completed.
    const liveProcessIds = new Set<string>();
    const notify = (method: string, params: unknown) => {
      const raw = decodeRecord(params).item;
      const item = typeof raw === "object" && raw !== null ? decodeRecord(raw) : {};
      if (typeof item.processId === "string") {
        if (method === "item/started") liveProcessIds.add(item.processId);
        if (method === "item/completed") liveProcessIds.delete(item.processId);
      }
      return emit({
        method,
        params: {
          ...(method === "item/started" || method.endsWith("/requestApproval")
            ? { startedAtMs: 1782622440500 }
            : method === "item/completed"
              ? { completedAtMs: 1782622450000 }
              : {}),
          ...decodeRecord(params),
        },
      });
    };
    const reply = (request: NativeRequest, result: unknown = {}) =>
      emit({ id: request.id, result });
    const reject = (request: NativeRequest) =>
      emit({ id: request.id, error: { code: -32000, message: "NATIVE_CANCELLATION_UNAVAILABLE" } });
    const recorded = yield* readProviderReplayTranscript(
      new URL("../../../testkit/fixtures/simple/codex_transcript.ndjson", import.meta.url),
    );
    const threadEntry = recorded.entries.find(
      (entry) => entry.type === "emit_inbound" && entry.label === "thread/start",
    );
    if (threadEntry?.type !== "emit_inbound")
      return yield* Effect.die("Missing native thread fixture");
    const recordedResult = decodeRecord(decodeRecord(threadEntry.frame).result);
    const threadResult = {
      ...recordedResult,
      thread: {
        ...decodeRecord(recordedResult.thread),
        id: nativeThreadId,
        sessionId: nativeThreadId,
      },
    };
    const write = (chunk: string | Uint8Array) =>
      Effect.gen(function* () {
        for (const line of (typeof chunk === "string" ? chunk : new TextDecoder().decode(chunk))
          .trim()
          .split("\n")) {
          const frame = decodeRecord(yield* decodeNativeJson(line).pipe(Effect.orDie));
          if (typeof frame.method !== "string") {
            responses.push(frame);
            yield* Deferred.succeed(responseObserved, undefined);
            continue;
          }
          if (frame.method === "initialized") continue;
          if (typeof frame.id !== "number" && typeof frame.id !== "string")
            return yield* Effect.die("Request has no id");
          const request = {
            id: frame.id,
            method: frame.method,
            params: decodeRecord(frame.params ?? {}),
          };
          requests.push(request);
          switch (request.method) {
            case "initialize":
              yield* reply(request, {
                userAgent: "r7-test",
                codexHome: "/workspace/.codex",
                platformFamily: "unix",
                platformOs: "linux",
              });
              break;
            case "thread/start":
              yield* reply(request, threadResult);
              break;
            // Every turn/start follows a config/read.
            case "config/read":
              yield* reply(request, { config: {}, origins: {} });
              break;
            // A thread's first turn on a connection names it.
            case "thread/name/set":
              yield* reply(request, {});
              break;
            case "thread/read":
              yield* reply(request, {
                thread: {
                  ...decodeRecord(threadResult.thread),
                  id: request.params.threadId,
                  sessionId: request.params.threadId,
                },
              });
              break;
            case "turn/start": {
              const turn = makeCodexReplayTurn({ id: rootTurnId, status: "inProgress" });
              yield* reply(request, { turn });
              yield* notify("turn/started", { threadId: nativeThreadId, turn });
              break;
            }
            case "thread/goal/get":
              yield* reply(request, { goal: null });
              break;
            case "thread/backgroundTerminals/list":
              yield* reply(request, {
                data: [...liveProcessIds].map((processId) => ({ processId })),
                nextCursor: null,
              });
              break;
            case "thread/goal/set":
              if (
                request.params.objective !== undefined ||
                (request.params.status === "active" && !options.holdGoalActivation)
              ) {
                yield* reply(request, { goal: goal(String(request.params.status)) });
                break;
              }
              yield* Queue.offer(controls.get(request.method)!, request);
              break;
            default: {
              const queue = controls.get(request.method);
              if (queue === undefined)
                return yield* Effect.die(`Unexpected native request ${request.method}`);
              yield* Queue.offer(queue, request);
            }
          }
        }
      });
    const events: Event[] = [];
    const watchers = new Map<Deferred.Deferred<Event>, (event: Event) => boolean>();
    const watch = (predicate: (event: Event) => boolean) =>
      Effect.suspend(() => {
        const existing = events.findLast(predicate);
        if (existing !== undefined) return Effect.succeed(existing);
        const received = Deferred.makeUnsafe<Event>();
        watchers.set(received, predicate);
        return Deferred.await(received).pipe(
          Effect.ensuring(Effect.sync(() => watchers.delete(received))),
        );
      });
    const adapter = yield* CodexAdapter.makeCodexAdapter({
      instanceId: CodexAdapterSupport.CODEX_DEFAULT_INSTANCE_ID,
      sampleUsage: { record: () => Effect.void },
      settings: DEFAULT_CODEX_SETTINGS,
      environment: {},
      clientFactory: {
        open: () =>
          Effect.gen(function* () {
            const client = yield* CodexClient.make(
              Stdio.make({
                args: Effect.succeed([]),
                stdin: Stream.fromQueue(inbound),
                stdout: () => Sink.forEach(write),
                stderr: () => Sink.drain,
              }),
            );
            yield* client.handleUnknownServerNotification((method, params) => {
              const id = decodeRecord(params).id;
              const barrier = typeof id === "number" ? readerBarriers.get(id) : undefined;
              return method === "r7/barrier" && barrier !== undefined
                ? Deferred.succeed(barrier, undefined).pipe(Effect.asVoid)
                : Effect.void;
            });
            return {
              ...client,
              raw: {
                ...client.raw,
                request: (method, params) =>
                  client.raw
                    .request(method, params)
                    .pipe(
                      Effect.onInterrupt(() =>
                        method === "thread/backgroundTerminals/terminate"
                          ? (options.interruptCleanup ?? Effect.void)
                          : Effect.void,
                      ),
                    ),
              },
            };
          }),
      },
      digest: yield* Digest.Digest,
      fileSystem: yield* FileSystem.FileSystem,
      idAllocator: yield* IdAllocator.IdAllocatorV2,
      serverConfig: yield* ProviderReplayHarness.makeReplayServerConfig("codex-cut-in-cohort").pipe(
        Effect.orDie,
      ),
    });
    const threadId = ThreadId.make("r7-app-thread");
    const runtime = yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("r7-session"),
      modelSelection: CODEX_TEST_MODEL_SELECTION,
      runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
    });
    const providerThread = yield* runtime.ensureThread({
      threadId,
      modelSelection: CODEX_TEST_MODEL_SELECTION,
      runtimePolicy: CODEX_TEST_RUNTIME_POLICY,
    });
    yield* runtime.events.pipe(
      Stream.runForEach((event) =>
        Effect.sync(() => {
          events.push(event);
          if (event.type === "turn_item.updated") runtime.onTurnItemDelivered?.(event.turnItem);
          for (const [received, predicate] of watchers)
            if (predicate(event)) Deferred.doneUnsafe(received, Effect.succeed(event));
        }),
      ),
      Effect.forkScoped({ startImmediately: true }),
    );
    const barrier = Effect.suspend(() => {
      const id = ++barrierOrdinal;
      const received = Deferred.makeUnsafe<void>();
      readerBarriers.set(id, received);
      return notify("r7/barrier", { id }).pipe(
        Effect.andThen(Deferred.await(received)),
        Effect.ensuring(Effect.sync(() => readerBarriers.delete(id))),
      );
    });
    const turnUpdates = (id: string) =>
      events.flatMap((event) =>
        event.type === "provider_turn.updated" && event.providerTurn.nativeTurnRef?.nativeId === id
          ? [event.providerTurn]
          : [],
      );
    const itemUpdates = (id: string) =>
      events.flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.nativeItemRef?.nativeId === id
          ? [event.turnItem]
          : [],
      );
    const end = (threadId: string, id: string, status: "completed" | "interrupted" | "failed") =>
      notify("turn/completed", {
        threadId,
        turn: {
          ...makeCodexReplayTurn({ id, status }),
          ...(status === "failed"
            ? { error: { message: "NATIVE_ROOT_FAILURE", codexErrorInfo: null } }
            : {}),
        },
      }).pipe(Effect.andThen(barrier));
    const item = (
      threadId: string,
      turnId: string,
      id: string,
      processId: string,
      completed = false,
    ) =>
      notify(completed ? "item/completed" : "item/started", {
        threadId,
        turnId,
        item: command(id, processId, completed),
      }).pipe(
        Effect.andThen(
          watch(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.nativeItemRef?.nativeId === id &&
              event.turnItem.status === (completed ? "completed" : "running"),
          ),
        ),
      );
    const child = Effect.gen(function* () {
      yield* notify("item/completed", {
        threadId: nativeThreadId,
        turnId: rootTurnId,
        item: {
          type: "subAgentActivity",
          id: "r7-spawn",
          kind: "started",
          agentThreadId: childThreadId,
          agentPath: "/root/r7-child",
        },
      });
      yield* notify("turn/started", {
        threadId: childThreadId,
        turn: makeCodexReplayTurn({ id: childTurnId, status: "inProgress" }),
      });
      yield* item(childThreadId, childTurnId, "child-command", "77");
    });
    const start = (text = "work") =>
      runtime
        .startTurn(
          makeCodexTestTurnInput({
            threadId,
            providerThread,
            now: DateTime.makeUnsafe(1782622440000),
            attemptId: RunAttemptId.make("r7-attempt"),
            text,
          }),
        )
        .pipe(
          Effect.andThen(
            watch(
              (event) =>
                event.type === "provider_turn.updated" &&
                event.providerTurn.nativeTurnRef?.nativeId === rootTurnId,
            ),
          ),
          Effect.asVoid,
        );
    const rootId = () => {
      const id = turnUpdates(rootTurnId)[0]?.id;
      if (id === undefined) throw new Error("Missing root turn");
      return id;
    };
    const cutIn = Effect.suspend(() =>
      runtime.interruptTurn({
        providerThread,
        providerTurnId: rootId(),
        requestRuntimeRestart: true,
        replacementFollows: true,
      }),
    );
    const stop = Effect.suspend(() =>
      runtime.interruptTurn({
        providerThread,
        providerTurnId: rootId(),
        requestRuntimeRestart: true,
      }),
    );
    const hold = Effect.suspend(
      () =>
        runtime.endedTurnHold?.({ providerThread, providerTurnId: rootId() }) ?? Effect.undefined,
    );
    const take = (method: string) => Queue.take(controls.get(method)!);
    const pending = runtime.hasPendingBackgroundWork ?? Effect.die("Missing pending work probe");
    const childProviderThread = () => {
      const event = events.find(
        (event) =>
          event.type === "provider_thread.updated" &&
          event.providerThread.nativeThreadRef?.nativeId === childThreadId,
      );
      if (event?.type !== "provider_thread.updated")
        throw new Error("Missing child provider thread");
      return event.providerThread;
    };
    const pendingChild = Effect.suspend(
      () =>
        runtime.hasPendingBackgroundWorkForThread?.(childProviderThread()) ??
        Effect.die("Missing thread pending work probe"),
    );
    const terminals = () => events.filter((event) => event.type === "turn.terminal");
    return {
      runtime,
      providerThread,
      threadId,
      events,
      requests,
      responses,
      responseObserved,
      emit,
      notify,
      reply,
      reject,
      watch,
      barrier,
      turnUpdates,
      itemUpdates,
      end,
      item,
      child,
      start,
      cutIn,
      stop,
      hold,
      take,
      pending,
      pendingChild,
      terminals,
    };
  });

  type Boundary = Effect.Success<ReturnType<typeof makeBoundary>>;

  const forkCall = (call: Boundary["cutIn"]) =>
    call.pipe(Effect.forkScoped({ startImmediately: true }));

  const takeBeforeExit = <A, E>(h: Boundary, fiber: Fiber.Fiber<A, E>, method: string) =>
    Effect.raceFirst(
      h.take(method),
      Fiber.await(fiber).pipe(Effect.andThen(Effect.die(`Call exited before ${method}`))),
    );

  const ackRoot = (h: Boundary) =>
    Effect.gen(function* () {
      const request = yield* h.take("turn/interrupt");
      assert.equal(request.params.turnId, rootTurnId);
      yield* h.reply(request);
      yield* h.end(nativeThreadId, rootTurnId, "interrupted");
    });

  const assertReleased = (h: Boundary, rootStatus = "interrupted") => {
    assert.equal(h.turnUpdates(rootTurnId).at(-1)?.status, rootStatus);
    assert.lengthOf(
      h.turnUpdates(rootTurnId).filter((turn) => turn.status !== "running"),
      1,
    );
    assert.lengthOf(h.terminals(), 1);
    const rootEnd = h.events.findIndex(
      (event) =>
        event.type === "provider_turn.updated" &&
        event.providerTurn.id === h.turnUpdates(rootTurnId)[0]?.id &&
        event.providerTurn.status !== "running",
    );
    const terminal = h.events.findIndex((event) => event.type === "turn.terminal");
    assert.isAbove(terminal, rootEnd);
  };

  it.effect.each([false, true])(
    "contains an answered silent child before release, retry=%s (N1/N2)",
    (retry) =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.item(nativeThreadId, rootTurnId, "root-command", "99");
        yield* h.child;
        let call = yield* forkCall(h.cutIn);
        yield* ackRoot(h);
        const child = yield* h.take("turn/interrupt");
        assert.equal(child.params.turnId, childTurnId);
        yield* h.reply(child);
        const rootTerminate = yield* h.take("thread/backgroundTerminals/terminate");
        assert.equal(rootTerminate.params.processId, "99");
        yield* h.reply(rootTerminate, { terminated: true });
        const terminate = yield* h.take("thread/backgroundTerminals/terminate");
        assert.equal(terminate.params.processId, "77");
        assert.equal(h.turnUpdates(rootTurnId).at(-1)?.status, "running");
        assert.equal(h.itemUpdates("child-command").at(-1)?.status, "running");
        if (retry) {
          yield* h.reject(terminate);
          yield* TestClock.adjust("10 seconds");
          yield* h.reject(yield* h.take("thread/backgroundTerminals/terminate"));
          const failed = yield* Fiber.await(call);
          assert.equal(failed._tag, "Failure");
          assert.isTrue(yield* h.pending);
          assert.lengthOf(h.terminals(), 0);
          assert.equal(h.turnUpdates(childTurnId).at(-1)?.status, "running");
          call = yield* forkCall(h.cutIn);
          const next = yield* takeBeforeExit(h, call, "thread/backgroundTerminals/terminate");
          yield* h.reply(next, { terminated: true });
        } else yield* h.reply(terminate, { terminated: true });
        yield* TestClock.adjust("10 seconds");
        yield* Fiber.join(call);
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h);
        assert.isFalse(yield* h.pending);
        assert.lengthOf(
          h.requests.filter(
            (request) =>
              request.method === "turn/interrupt" && request.params.turnId === childTurnId,
          ),
          1,
        );
        assert.deepEqual(
          h.itemUpdates("child-command").map((item) => item.status),
          ["running", "interrupted"],
        );
        assert.lengthOf(
          h.requests.filter(
            (request) =>
              request.method === "thread/backgroundTerminals/terminate" &&
              request.params.processId === "99",
          ),
          1,
        );
        assert.deepEqual(
          h.itemUpdates("root-command").map((item) => item.status),
          ["running", "interrupted"],
        );
        assert.lengthOf(
          h.turnUpdates(childTurnId).filter((turn) => turn.status === "interrupted"),
          1,
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("bounds an unanswered interrupt and ignores its late response on retry (N3)", () =>
    Effect.gen(function* () {
      const h = yield* makeBoundary();
      yield* h.start();
      yield* h.child;
      const first = yield* forkCall(h.cutIn);
      yield* ackRoot(h);
      const unanswered = yield* h.take("turn/interrupt");
      yield* TestClock.adjust("10 seconds");
      const exit = first.pollUnsafe();
      assert.isDefined(exit, "the actual request bound must finish the call");
      if (exit?._tag !== "Failure") return assert.fail("Unanswered interrupt succeeded");
      assert.include(Cause.pretty(exit.cause), "did not acknowledge");
      assert.equal(h.turnUpdates(childTurnId).at(-1)?.status, "running");
      assert.lengthOf(h.terminals(), 0);
      yield* h.reply(unanswered);
      yield* h.barrier;
      const retry = yield* forkCall(h.cutIn);
      const child = yield* takeBeforeExit(h, retry, "turn/interrupt");
      assert.equal(child.params.turnId, childTurnId);
      yield* h.reply(child);
      yield* h.end(childThreadId, childTurnId, "interrupted");
      yield* h.reply(yield* h.take("thread/backgroundTerminals/terminate"), { terminated: true });
      yield* Fiber.join(retry);
      yield* h.watch((event) => event.type === "turn.terminal");
      assertReleased(h);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect.each([false, true])(
    "keeps ordinary Stop's silent-child outcome, failed containment=%s (N4)",
    (failure) =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        const call = yield* forkCall(h.stop);
        yield* ackRoot(h);
        yield* h.reply(yield* h.take("turn/interrupt"));
        const terminate = yield* h.take("thread/backgroundTerminals/terminate");
        if (failure) yield* h.reject(terminate);
        else yield* h.reply(terminate, { terminated: true });
        yield* TestClock.adjust("10 seconds");
        if (failure) yield* h.reject(yield* h.take("thread/backgroundTerminals/terminate"));
        const result = yield* Fiber.await(call);
        assert.equal(result._tag, failure ? "Failure" : "Success");
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h);
        assert.isFalse(yield* h.pending);
        assert.equal(h.turnUpdates(childTurnId).at(-1)?.status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect(
    "adopts the native failed root that ends during goal pause without reopening it (N6)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        yield* h.notify("thread/goal/updated", {
          threadId: nativeThreadId,
          turnId: rootTurnId,
          goal: goal("active"),
        });
        yield* h.barrier;
        const call = yield* forkCall(h.cutIn);
        const pause = yield* h.take("thread/goal/set");
        yield* h.end(nativeThreadId, rootTurnId, "failed");
        yield* h.watch(
          (event) =>
            event.type === "provider_turn.updated" && event.providerTurn.status === "failed",
        );
        assert.equal(
          yield* h.hold,
          "cut-in",
          "the running pause call already owns first-Stop reach",
        );
        yield* h.reply(pause, { goal: goal("paused") });
        const child = yield* takeBeforeExit(h, call, "turn/interrupt");
        assert.equal(child.params.turnId, childTurnId);
        yield* h.reply(child);
        yield* h.end(childThreadId, childTurnId, "interrupted");
        yield* h.reply(yield* h.take("thread/backgroundTerminals/terminate"), { terminated: true });
        yield* Fiber.join(call);
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h, "failed");
        assert.deepEqual(
          h.turnUpdates(rootTurnId).map((turn) => turn.status),
          ["running", "failed"],
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect.each(["completed", "failed"] as const)(
    "lets ordinary Stop reach a live child after a natural %s root end (#332)",
    (rootStatus) =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        yield* h.end(nativeThreadId, rootTurnId, rootStatus);
        const call = yield* forkCall(h.stop);
        const child = yield* takeBeforeExit(h, call, "turn/interrupt");
        assert.equal(child.params.turnId, childTurnId);
        yield* h.reply(child);
        yield* h.end(childThreadId, childTurnId, "interrupted");
        const terminate = yield* h.take("thread/backgroundTerminals/terminate");
        assert.equal(terminate.params.processId, "77");
        yield* h.reply(terminate, { terminated: true });
        yield* Fiber.join(call);
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h, rootStatus);
        assert.isFalse(yield* h.pending);
        assert.equal(h.turnUpdates(childTurnId).at(-1)?.status, "interrupted");
        assert.deepEqual(
          h.itemUpdates("child-command").map((item) => item.status),
          ["running", "interrupted"],
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps a failed root's process tracking for Stop while its child runs (#332)", () =>
    Effect.gen(function* () {
      const h = yield* makeBoundary();
      yield* h.start();
      yield* h.item(nativeThreadId, rootTurnId, "root-command", "99");
      yield* h.child;
      yield* h.end(nativeThreadId, rootTurnId, "failed");
      const call = yield* forkCall(h.stop);
      const child = yield* takeBeforeExit(h, call, "turn/interrupt");
      assert.equal(child.params.turnId, childTurnId);
      yield* h.reply(child);
      yield* h.end(childThreadId, childTurnId, "interrupted");
      const terminated = new Set<unknown>();
      for (let index = 0; index < 2; index++) {
        const terminate = yield* takeBeforeExit(h, call, "thread/backgroundTerminals/terminate");
        terminated.add(terminate.params.processId);
        yield* h.reply(terminate, { terminated: true });
      }
      assert.deepEqual([...terminated].sort(), ["77", "99"]);
      yield* Fiber.join(call);
      yield* h.watch((event) => event.type === "turn.terminal");
      assertReleased(h, "failed");
      assert.isFalse(yield* h.pending);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("releases a failed root's process tracking with its deferred terminal (#332)", () =>
    Effect.gen(function* () {
      const h = yield* makeBoundary();
      yield* h.start();
      yield* h.item(nativeThreadId, rootTurnId, "root-command", "99");
      yield* h.child;
      yield* h.end(nativeThreadId, rootTurnId, "failed");
      assert.lengthOf(h.terminals(), 0);
      yield* h.item(childThreadId, childTurnId, "child-command", "77", true);
      yield* h.end(childThreadId, childTurnId, "completed");
      yield* h.watch((event) => event.type === "turn.terminal");
      assertReleased(h, "failed");
      assert.isFalse(yield* h.pending);
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("reports exact deferred and cut-in ownership without changing a native failure", () =>
    Effect.gen(function* () {
      const h = yield* makeBoundary();
      yield* h.start();
      yield* h.child;
      yield* h.end(nativeThreadId, rootTurnId, "failed");
      yield* h.watch(
        (event) => event.type === "provider_turn.updated" && event.providerTurn.status === "failed",
      );
      const count = h.requests.length;
      assert.equal(yield* h.hold, "descendants");
      assert.equal(yield* h.hold, "descendants");
      assert.equal(h.requests.length, count, "the view must perform no native I/O");
      const view = h.runtime.endedTurnHold;
      if (view === undefined) return assert.fail("Missing Codex hold view");
      assert.equal(
        yield* view({
          providerThread: h.providerThread,
          providerTurnId: ProviderTurnId.make("another-turn"),
        }),
        undefined,
      );
      const call = yield* forkCall(h.cutIn);
      const child = yield* takeBeforeExit(h, call, "turn/interrupt");
      assert.equal(child.params.turnId, childTurnId);
      yield* h.reject(child);
      assert.equal((yield* Fiber.await(call))._tag, "Failure");
      assert.equal(yield* h.hold, "cut-in");
      yield* h.item(childThreadId, childTurnId, "child-command", "77", true);
      yield* h.end(childThreadId, childTurnId, "completed");
      yield* h.watch((event) => event.type === "turn.terminal");
      assertReleased(h, "failed");
      assert.equal(yield* h.hold, undefined);
      assert.deepEqual(
        h.turnUpdates(rootTurnId).map((turn) => turn.status),
        ["running", "failed"],
      );
      assert.lengthOf(
        h.requests.filter((request) => request.method === "turn/interrupt"),
        1,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect(
    "retains a completed late child's process 88 admitted during the final terminate reply (N9)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        yield* h.end(nativeThreadId, rootTurnId, "completed");
        const call = yield* forkCall(h.cutIn);
        const first = yield* takeBeforeExit(h, call, "turn/interrupt");
        assert.equal(first.params.turnId, childTurnId);
        yield* h.reply(first);
        const initialTerminate = yield* h.take("thread/backgroundTerminals/terminate");
        assert.equal(yield* h.hold, "cut-in");
        const startChild = (id: string) =>
          h
            .notify("turn/started", {
              threadId: childThreadId,
              turn: makeCodexReplayTurn({ id, status: "inProgress" }),
            })
            .pipe(
              Effect.andThen(
                h.watch(
                  (event) =>
                    event.type === "provider_turn.updated" &&
                    event.providerTurn.nativeTurnRef?.nativeId === id,
                ),
              ),
            );
        // Each new turn follows its predecessor's native end. Turn 3 arrives
        // after the late-descendant snapshot, so only the final rescan reaches it.
        yield* h.end(childThreadId, childTurnId, "interrupted");
        yield* startChild("child-turn-2");
        yield* h.reject(initialTerminate);
        const second = yield* takeBeforeExit(h, call, "turn/interrupt");
        assert.equal(second.params.turnId, "child-turn-2");
        yield* h.end(childThreadId, "child-turn-2", "interrupted");
        yield* startChild("child-turn-3");
        yield* h.reply(second);
        // Keep 77 uncontained across the gap between turns 2 and 3. Otherwise
        // native completion legitimately releases the cohort before turn 3 exists.
        const beforeRescan = yield* takeBeforeExit(h, call, "thread/backgroundTerminals/terminate");
        assert.equal(beforeRescan.params.processId, "77");
        yield* h.reply(beforeRescan, { terminated: true });
        const third = yield* takeBeforeExit(h, call, "turn/interrupt");
        assert.equal(third.params.turnId, "child-turn-3");
        yield* h.item(childThreadId, "child-turn-3", "rescan-command", "99");
        yield* h.end(childThreadId, "child-turn-3", "interrupted");
        yield* h.reply(third);
        const finalTerminate = yield* takeBeforeExit(
          h,
          call,
          "thread/backgroundTerminals/terminate",
        );
        assert.equal(finalTerminate.params.processId, "99");
        yield* startChild("late-turn");
        yield* h.item(childThreadId, "late-turn", "late-command", "88");
        yield* h.end(childThreadId, "late-turn", "completed");
        yield* h.reply(finalTerminate, { terminated: true });
        // No native turn is active, but 88 is still running. An active-only
        // success tail would publish an invented command end and lose its owner.
        const result = yield* Fiber.await(call);
        assert.equal(result._tag, "Failure");
        assert.equal(h.itemUpdates("late-command").at(-1)?.status, "running");
        assert.equal(yield* h.hold, "cut-in");
        assert.isTrue(yield* h.pendingChild);
        const retry = yield* forkCall(h.cutIn);
        const lateTerminate = yield* takeBeforeExit(
          h,
          retry,
          "thread/backgroundTerminals/terminate",
        );
        assert.equal(lateTerminate.params.processId, "88");
        yield* h.reply(lateTerminate, { terminated: true });
        yield* Fiber.join(retry);
        yield* h.watch(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "late-command" &&
            event.turnItem.status === "interrupted",
        );
        assert.deepEqual(
          h.itemUpdates("late-command").map((item) => item.status),
          ["running", "interrupted"],
        );
        assert.deepEqual(
          h.turnUpdates(rootTurnId).map((turn) => turn.status),
          ["running", "completed"],
        );
        assert.isFalse(yield* h.pendingChild);
        assert.equal(yield* h.hold, undefined);
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect(
    "keeps publication owned when cancelled at native containment, then Stop releases it once (N10/N16)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        const call = yield* forkCall(h.cutIn);
        yield* ackRoot(h);
        yield* h.reply(yield* h.take("turn/interrupt"));
        yield* h.end(childThreadId, childTurnId, "interrupted");
        const terminate = yield* h.take("thread/backgroundTerminals/terminate");
        assert.isTrue(yield* h.pendingChild);
        yield* Fiber.interrupt(call);
        yield* h.reply(terminate, { terminated: true });
        yield* h.barrier;
        assert.equal(yield* h.hold, "cut-in");
        assert.lengthOf(h.terminals(), 0);
        assert.equal(h.turnUpdates(rootTurnId).at(-1)?.status, "running");
        assert.equal(h.itemUpdates("child-command").at(-1)?.status, "running");
        const stop = yield* forkCall(h.stop);
        yield* h.reply(yield* takeBeforeExit(h, stop, "thread/backgroundTerminals/terminate"), {
          terminated: true,
        });
        yield* Fiber.join(stop);
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h);
        assert.lengthOf(
          h.itemUpdates("child-command").filter((item) => item.status === "interrupted"),
          1,
        );
        assert.isFalse(yield* h.pendingChild);
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect(
    "leaves later native work outside a cohort that released before its interrupt answer (L10)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        yield* h.end(nativeThreadId, rootTurnId, "completed");
        const call = yield* forkCall(h.cutIn);
        const child = yield* takeBeforeExit(h, call, "turn/interrupt");
        // Codex's native end and the process's own completion settle the cohort
        // while the earlier interrupt request is still awaiting its answer.
        yield* h.item(childThreadId, childTurnId, "child-command", "77", true);
        yield* h.end(childThreadId, childTurnId, "completed");
        assert.isFalse(yield* h.pending);
        yield* h.notify("turn/started", {
          threadId: childThreadId,
          turn: makeCodexReplayTurn({ id: "after-release", status: "inProgress" }),
        });
        yield* h.item(childThreadId, "after-release", "after-release-command", "88");
        yield* h.reply(child);
        yield* Effect.raceFirst(
          Fiber.join(call),
          h
            .take("turn/interrupt")
            .pipe(Effect.andThen(Effect.die("A released cut-in reached later native work"))),
        );
        assert.equal(h.itemUpdates("after-release-command").at(-1)?.status, "running");
        assert.isTrue(yield* h.pendingChild);
        assert.equal(yield* h.hold, undefined);
        yield* h.item(childThreadId, "after-release", "after-release-command", "88", true);
        yield* h.end(childThreadId, "after-release", "completed");
        assert.isFalse(yield* h.pendingChild);
        assert.deepEqual(
          h.itemUpdates("after-release-command").map((item) => item.status),
          ["running", "completed"],
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("joins an exiting cut-in before Stop installs its completion waiter (N13)", () =>
    Effect.gen(function* () {
      const cleanupStarted = yield* Deferred.make<void>();
      const finishCleanup = yield* Deferred.make<void>();
      const h = yield* makeBoundary({
        interruptCleanup: Deferred.succeed(cleanupStarted, undefined).pipe(
          Effect.andThen(Deferred.await(finishCleanup)),
        ),
      });
      yield* h.start();
      yield* h.child;
      const call = yield* forkCall(h.cutIn);
      yield* ackRoot(h);
      yield* h.reply(yield* h.take("turn/interrupt"));
      yield* h.take("thread/backgroundTerminals/terminate");
      const stop = yield* forkCall(h.stop);
      const cancelling = yield* Fiber.interrupt(call).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.await(cleanupStarted);
      // The serial reader remains live while cleanup is held. Let an actual
      // native frame pass before observing whether Stop has sent any I/O.
      yield* h.barrier;
      const terminationCountDuringCleanup = h.requests.filter(
        (request) => request.method === "thread/backgroundTerminals/terminate",
      ).length;
      const stopDuringCleanup = stop.pollUnsafe();
      yield* Deferred.succeed(finishCleanup, undefined);
      yield* Fiber.join(cancelling);
      assert.equal(
        terminationCountDuringCleanup,
        1,
        "Stop must join the old call's actual cleanup",
      );
      assert.equal(stopDuringCleanup, undefined);
      yield* h.reply(yield* takeBeforeExit(h, stop, "thread/backgroundTerminals/terminate"), {
        terminated: true,
      });
      yield* h.end(childThreadId, childTurnId, "interrupted");
      // No clock advance: Stop's real completion waiter must survive old cleanup.
      yield* Fiber.join(stop);
      yield* h.watch((event) => event.type === "turn.terminal");
      assertReleased(h);
      assert.lengthOf(
        h.requests.filter(
          (request) => request.method === "turn/interrupt" && request.params.turnId === childTurnId,
        ),
        1,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect.each(["unanswered", "rejected"] as const)(
    "fails a %s goal pause before sending an interrupt and retains goal ownership (N12a)",
    (mode) =>
      Effect.gen(function* () {
        const h = yield* makeBoundary({ holdGoalActivation: true });
        const starting = yield* h
          .start("/goal Ship")
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const activation = yield* h.take("thread/goal/set");
        assert.equal(activation.params.status, "active");
        yield* h.notify("thread/goal/updated", {
          threadId: nativeThreadId,
          turnId: rootTurnId,
          goal: goal("active"),
        });
        yield* h.barrier;
        const call = yield* forkCall(h.cutIn);
        const pause = yield* h.take("thread/goal/set");
        if (mode === "rejected") yield* h.reject(pause);
        else yield* TestClock.adjust("10 seconds");
        const result = call.pollUnsafe();
        if (mode === "rejected") {
          const failed = yield* Effect.raceFirst(
            Fiber.await(call),
            h
              .take("turn/interrupt")
              .pipe(
                Effect.andThen(Effect.die("A rejected goal pause must fail before any interrupt")),
              ),
          );
          assert.equal(failed._tag, "Failure");
        } else assert.isDefined(result, "the initial goal pause must be bounded");
        const exit = yield* Fiber.await(call);
        assert.equal(exit._tag, "Failure");
        if (exit._tag === "Failure")
          assert.include(Cause.pretty(exit.cause), "did not pause the goal within 10 seconds");
        assert.lengthOf(
          h.requests.filter((request) => request.method === "turn/interrupt"),
          0,
        );
        yield* h.reply(activation, { goal: goal("active") });
        // A failed cut-in must not mark the activation stopped and make the
        // original /goal caller pause it again when its response arrives.
        yield* Effect.raceFirst(
          Fiber.join(starting),
          h
            .take("thread/goal/set")
            .pipe(
              Effect.andThen(Effect.die("A failed cut-in stopped the pending goal activation")),
            ),
        );
        yield* h.end(nativeThreadId, rootTurnId, "completed");
        assert.lengthOf(h.terminals(), 0);
        yield* h.notify("turn/started", {
          threadId: nativeThreadId,
          turn: makeCodexReplayTurn({ id: "goal-next", status: "inProgress" }),
        });
        const next = yield* h.watch(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeTurnRef?.nativeId === "goal-next",
        );
        assert.equal(
          next.type === "provider_turn.updated" && next.providerTurn.runAttemptId,
          RunAttemptId.make("r7-attempt"),
        );
        assert.lengthOf(h.terminals(), 0);
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect.each([false, true])(
    "retains a held goal through failed cut-in and its factual continuation=%s (N10b/N12c-d)",
    (continuation) =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start("/goal Ship");
        yield* h.child;
        yield* h.end(nativeThreadId, rootTurnId, "completed");
        const root = h.turnUpdates(rootTurnId)[0];
        if (root === undefined) return assert.fail("Missing held goal root");
        const steering = continuation
          ? yield* h.runtime
              .steerTurn({
                ...makeCodexTestTurnInput({
                  threadId: h.threadId,
                  providerThread: h.providerThread,
                  now: yield* DateTime.now,
                  attemptId: RunAttemptId.make("r7-attempt"),
                  text: "update the goal",
                }),
                providerTurnId: root.id,
              })
              .pipe(Effect.forkScoped({ startImmediately: true }))
          : undefined;
        const call = yield* forkCall(h.cutIn);
        yield* h.reply(yield* h.take("thread/goal/set"), { goal: goal("paused") });
        yield* h.reject(yield* h.take("turn/interrupt"));
        const failure = yield* Fiber.await(call);
        assert.equal(failure._tag, "Failure");
        assert.equal(h.turnUpdates(rootTurnId).at(-1)?.status, "running");
        assert.lengthOf(h.terminals(), 0);
        yield* TestClock.adjust("5 seconds");
        assert.lengthOf(h.terminals(), 0);
        if (steering !== undefined)
          assert.equal(
            steering.pollUnsafe(),
            undefined,
            "hold.next must stay unresolved until a factual transition",
          );
        if (continuation) {
          yield* h.notify("turn/started", {
            threadId: nativeThreadId,
            turn: makeCodexReplayTurn({ id: "goal-next", status: "inProgress" }),
          });
          const next = yield* h.watch(
            (event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.nativeTurnRef?.nativeId === "goal-next",
          );
          assert.equal(
            next.type === "provider_turn.updated" && next.providerTurn.runAttemptId,
            RunAttemptId.make("r7-attempt"),
          );
          const steer = yield* h.take("turn/steer");
          assert.equal(steer.params.expectedTurnId, "goal-next");
          yield* h.reply(steer, { turnId: "goal-next" });
          if (steering !== undefined) yield* Fiber.join(steering);
        }
        const retry = yield* forkCall(h.cutIn);
        const nextRequest = yield* takeBeforeExit(h, retry, "turn/interrupt");
        if (continuation) {
          assert.equal(nextRequest.params.turnId, "goal-next");
          yield* h.reply(nextRequest);
          yield* h.end(nativeThreadId, "goal-next", "interrupted");
          const child = yield* h.take("turn/interrupt");
          assert.equal(child.params.turnId, childTurnId);
          yield* h.reply(child);
        } else {
          assert.equal(nextRequest.params.turnId, childTurnId);
          yield* h.reply(nextRequest);
        }
        yield* h.end(childThreadId, childTurnId, "interrupted");
        yield* h.reply(yield* h.take("thread/backgroundTerminals/terminate"), { terminated: true });
        yield* Fiber.join(retry);
        yield* h.watch((event) => event.type === "turn.terminal");
        assert.lengthOf(h.terminals(), 1);
        assert.equal(h.terminals()[0]?.status, "interrupted");
        assert.deepEqual(
          h.turnUpdates(rootTurnId).map((turn) => turn.status),
          ["running", "completed"],
        );
        const commandEnd = h.events.findIndex(
          (event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "child-command" &&
            event.turnItem.status === "interrupted",
        );
        const terminal = h.events.findIndex((event) => event.type === "turn.terminal");
        assert.isAbove(terminal, commandEnd);
        if (!continuation) {
          assert.deepEqual(
            h.events.slice(commandEnd + 1, terminal + 1).map((event) => event.type),
            ["provider_turn.updated", "turn.terminal"],
            "release publishes its kept command, held goal end and terminal contiguously",
          );
        }
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect(
    "keeps a child's approval answerable on the withheld root until true release (N15)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeBoundary();
        yield* h.start();
        yield* h.child;
        yield* h.emit({
          id: "native-approval",
          method: "item/commandExecution/requestApproval",
          params: {
            threadId: childThreadId,
            turnId: childTurnId,
            itemId: "child-approval",
            command: "sensitive command",
            startedAtMs: 1782622440500,
            // Full access still asks about a managed-network command; others it accepts itself.
            networkApprovalContext: { host: "example.com", protocol: "https" },
          },
        });
        const approval = yield* h.watch((event) => event.type === "runtime_request.updated");
        if (approval.type !== "runtime_request.updated")
          return assert.fail("Missing native approval");
        assert.equal(approval.runtimeRequest.providerTurnId, h.turnUpdates(rootTurnId)[0]?.id);
        const call = yield* forkCall(h.cutIn);
        yield* ackRoot(h);
        yield* h.reject(yield* h.take("turn/interrupt"));
        assert.equal((yield* Fiber.await(call))._tag, "Failure");
        assert.equal(h.turnUpdates(rootTurnId).at(-1)?.status, "running");
        assert.lengthOf(h.terminals(), 0);
        yield* h.runtime.respondToRuntimeRequest({
          requestId: approval.runtimeRequest.id,
          decision: "accept",
        });
        yield* Deferred.await(h.responseObserved);
        assert.deepEqual(h.responses.find((frame) => frame.id === "native-approval")?.result, {
          decision: "accept",
        });
        yield* h.item(childThreadId, childTurnId, "child-command", "77", true);
        yield* h.end(childThreadId, childTurnId, "completed");
        yield* h.watch((event) => event.type === "turn.terminal");
        assertReleased(h);
        assert.equal(h.itemUpdates("child-command").at(-1)?.status, "completed");
        const completedCommand = h.itemUpdates("child-command").at(-1);
        assert.equal(
          completedCommand?.type === "command_execution" && completedCommand.output,
          "REAL_NATIVE_OUTPUT",
        );
      }).pipe(Effect.scoped, Effect.provide(layers)),
  );

  it.effect("keeps reading native frames while a late child's interrupt awaits its reply", () =>
    Effect.gen(function* () {
      const lateChildTurnId = "r7-late-child-turn";
      const h = yield* makeBoundary();
      yield* h.start();
      yield* h.child;
      yield* h.end(nativeThreadId, rootTurnId, "failed");
      yield* h.notify("turn/started", {
        threadId: childThreadId,
        turn: makeCodexReplayTurn({ id: lateChildTurnId, status: "inProgress" }),
      });
      const interrupt = yield* h.take("turn/interrupt");
      assert.equal(interrupt.params.turnId, lateChildTurnId);
      // The reply is parsed by the same reader that delivered turn/started, so
      // a frame behind the unanswered interrupt must pass with no clock advance.
      yield* h.barrier;
      yield* h.reply(interrupt);
      yield* h.end(childThreadId, lateChildTurnId, "interrupted");
      assert.lengthOf(h.turnUpdates(lateChildTurnId), 0);
      assert.lengthOf(
        h.requests.filter(
          (request) =>
            request.method === "turn/interrupt" && request.params.turnId === lateChildTurnId,
        ),
        1,
      );
    }).pipe(Effect.scoped, Effect.provide(layers)),
  );
});
