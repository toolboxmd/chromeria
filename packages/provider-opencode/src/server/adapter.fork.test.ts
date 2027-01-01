import * as FileSystem from "effect/FileSystem";
import { assert, describe, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { OpencodeClient } from "@opencode-ai/sdk/v2";
import type { ThreadBare } from "@t3tools/contracts/bareLaunch";
import {
  EnvironmentId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  MessageId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import type {
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { OpenCodeSettings } from "../settings.ts";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as OpenCodeRuntime from "./OpenCodeRuntime.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { OPEN_CODE_BARE_CONFIG } from "@t3tools/provider-core/server/BareProviderRuntime";

import { openCodePermissionRules, makeOpenCodeAdapter, OPENCODE_PROVIDER } from "./adapter.ts";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

const OPEN_CODE_TEST_SETTINGS = Schema.decodeSync(OpenCodeSettings)({
  serverUrl: "http://test.invalid",
});

function promiseGate<A>() {
  let resolve!: (value: A) => void;
  const promise = new Promise<A>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

function asyncEventStream() {
  const values: Array<{ value: unknown; handled: ReturnType<typeof promiseGate<void>> }> = [];
  const waiters: Array<(value: IteratorResult<unknown>) => void> = [];
  let previousHandled: ReturnType<typeof promiseGate<void>> | undefined;
  let closed = false;
  return {
    close() {
      closed = true;
      for (const waiter of waiters.splice(0)) waiter({ done: true, value: undefined });
    },
    push(value: unknown) {
      const handled = promiseGate<void>();
      const waiter = waiters.shift();
      if (waiter) {
        previousHandled = handled;
        waiter({ done: false, value });
      } else values.push({ value, handled });
      return handled.promise;
    },
    stream: {
      [Symbol.asyncIterator]() {
        return {
          next: () => {
            previousHandled?.resolve();
            if (closed) return Promise.resolve({ done: true as const, value: undefined });
            const entry = values.shift();
            if (entry !== undefined) {
              previousHandled = entry.handled;
              return Promise.resolve({ done: false as const, value: entry.value });
            }
            return new Promise<IteratorResult<unknown>>((resolve) => waiters.push(resolve));
          },
        };
      },
    },
  };
}

const OPENCODE_TEST_SETTINGS = Schema.decodeSync(OpenCodeSettings)({});

const layerSession = Layer.merge(IdAllocator.layer, McpProviderSessions.layer).pipe(
  Layer.provide(NodeCrypto.layerSecureRandom),
);

function runtimePolicy(
  runtimeMode: ProviderAdapter.ProviderAdapterRuntimePolicy["runtimeMode"],
  override: Partial<ProviderAdapter.ProviderAdapterRuntimePolicy> = {},
): ProviderAdapter.ProviderAdapterRuntimePolicy {
  return ProviderAdapter.ProviderAdapterRuntimePolicy.make({
    runtimeMode,
    interactionMode: "default",
    cwd: null,
    ...override,
  });
}

// Turns reach orchestration only as `provider_turn.updated` events, so tests read them there.
function trackProviderTurns(
  runtime: Pick<ProviderAdapter.ProviderAdapterSessionRuntime, "events">,
) {
  const turns = new Map<string, OrchestrationV2ProviderTurn>();
  const events = runtime.events.pipe(
    Stream.tap((event) =>
      Effect.sync(() => {
        if (event.type === "provider_turn.updated") {
          turns.set(event.providerTurn.id, event.providerTurn);
        }
      }),
    ),
  );
  const awaitTurns = Effect.fnUntraced(function* (
    predicate: (turns: ReadonlyArray<OrchestrationV2ProviderTurn>) => boolean,
  ) {
    const seen = () => [...turns.values()];
    if (!predicate(seen())) {
      yield* events.pipe(
        Stream.takeUntil(() => predicate(seen())),
        Stream.runDrain,
      );
    }
    return seen();
  });
  const awaitLatestTurn = (
    predicate: (turn: OrchestrationV2ProviderTurn) => boolean = () => true,
  ) =>
    awaitTurns((seen) => seen.length > 0 && predicate(seen.at(-1)!)).pipe(
      Effect.map((seen) => seen.at(-1)!),
    );
  return { events, awaitTurns, awaitLatestTurn };
}

const makeOpenCodeRuntimeHarness = Effect.fn("makeOpenCodeRuntimeHarness")(function* (
  suffix: string,
  nativeSessionId: string,
  client: object,
  host: Partial<ProviderHost.ProviderHost["Service"]> = {},
  bareRoot?: string,
  initialAgent?: string,
  turnSettings: {
    readonly model?: string;
    readonly exitCode?: Effect.Effect<number>;
    readonly options?: ReadonlyArray<ProviderOptionSelection>;
    readonly interactionMode?: ProviderAdapter.ProviderAdapterRuntimePolicy["interactionMode"];
    readonly attachments?: ProviderAdapter.ProviderAdapterTurnInput["message"]["attachments"];
    readonly backgroundCompaction?: boolean | Effect.Effect<boolean>;
    readonly bareAdditions?: ThreadBare["additions"];
  } = {},
) {
  const instanceId = ProviderInstanceId.make(`opencode-${suffix}`);
  const threadId = ThreadId.make(`thread-opencode-${suffix}`);
  const modelSelection = {
    instanceId,
    model: turnSettings.model ?? "anthropic/claude-sonnet",
    options:
      turnSettings.options ??
      (initialAgent === undefined ? [] : [{ id: "agent", value: initialAgent }]),
  };
  const policy = runtimePolicy("full-access", {
    cwd: "/workspace",
    interactionMode: turnSettings.interactionMode ?? "default",
    ...(bareRoot === undefined ? {} : { bare: { additions: turnSettings.bareAdditions ?? [] } }),
  });
  const adapter = yield* makeOpenCodeAdapter({
    instanceId,
    settings: bareRoot === undefined ? OPEN_CODE_TEST_SETTINGS : OPENCODE_TEST_SETTINGS,
    environment: bareRoot === undefined ? {} : { HOME: bareRoot },
  }).pipe(
    Effect.provideService(OpenCodeRuntime.OpenCodeRuntime, {
      connectToOpenCodeServer: () =>
        Effect.succeed({
          url: "http://test.invalid",
          version: "1.14.19",
          external: bareRoot === undefined && turnSettings.exitCode === undefined,
          exitCode: turnSettings.exitCode ?? null,
        }),
      createOpenCodeSdkClient: () => Effect.succeed(client),
    } as unknown as OpenCodeRuntime.OpenCodeRuntime["Service"]),
    Effect.provideService(ProviderHost.ProviderHost, {
      paths: { cwd: "/workspace", stateDir: bareRoot },
      resolveAttachmentPath: () => null,
      compatibility: () => Effect.undefined,
      ...host,
    } as unknown as ProviderHost.ProviderHost["Service"]),
    Effect.provide(NodeServices.layer),
  );
  const runtime = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make(`session-opencode-${suffix}`),
    modelSelection,
    runtimePolicy: policy,
    backgroundCompaction: Effect.isEffect(turnSettings.backgroundCompaction)
      ? turnSettings.backgroundCompaction
      : Effect.succeed(turnSettings.backgroundCompaction ?? false),
  });
  const providerThread = yield* runtime.ensureThread({
    threadId,
    modelSelection,
    runtimePolicy: policy,
  });
  const now = yield* DateTime.now;
  const startTurn = (
    text = "hello",
    startProviderThread: OrchestrationV2ProviderThread = providerThread,
    turnPolicyOrOverride:
      | ProviderAdapter.ProviderAdapterRuntimePolicy
      | Partial<ProviderAdapter.ProviderAdapterTurnInput> = policy,
    resume = false,
    turnKey = suffix,
    continuation?: { model?: string },
  ) =>
    runtime.startTurn({
      appThread: {
        id: threadId,
        projectId: ProjectId.make(`project-opencode-${suffix}`),
        title: suffix,
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        activeProviderThreadId: providerThread.id,
        lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
        forkedFrom: null,
        createdBy: "user",
        creationSource: "web",
        createdAt: now,
        updatedAt: now,
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        lastVisitedAt: null,
        deletedAt: null,
      },
      threadId,
      runId: RunId.make(`run-opencode-${turnKey}`),
      runOrdinal: 1,
      providerTurnOrdinal: 1,
      attemptId: RunAttemptId.make(`attempt-opencode-${turnKey}`),
      rootNodeId: NodeId.make(`node-opencode-${turnKey}`),
      providerThread: startProviderThread,
      ...(resume ? { resume: true as const } : {}),
      message: {
        createdBy: continuation === undefined ? "user" : "agent",
        creationSource: continuation === undefined ? "web" : "provider",
        messageId: MessageId.make(`message-opencode-${turnKey}`),
        text,
        attachments: turnSettings.attachments ?? [],
      },
      modelSelection: { ...modelSelection, model: continuation?.model ?? modelSelection.model },
      runtimePolicy: "runtimeMode" in turnPolicyOrOverride ? turnPolicyOrOverride : policy,
      ...("runtimeMode" in turnPolicyOrOverride ? {} : turnPolicyOrOverride),
    });
  return {
    ...trackProviderTurns(runtime),
    modelSelection,
    nativeSessionId,
    now,
    policy,
    providerThread,
    runId: RunId.make(`run-opencode-${suffix}`),
    runtime,
    startTurn,
    threadId,
  };
});

describe("OpenCodeAdapter (fork)", () => {
  // A bare thread limited to named T3 tools cannot list tool_search, so deferral would hide them all.
  it.effect.each([
    { name: "an ordinary thread", additions: undefined, deferred: true },
    { name: "a bare thread with the whole T3 server", additions: [{}], deferred: true },
    {
      name: "a bare thread with one selected T3 tool",
      additions: [{ tool: "preview_open" }],
      deferred: false,
    },
  ] as const)("registers the T3 MCP server for $name", ({ additions, deferred }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = additions === undefined ? undefined : yield* fs.makeTempDirectoryScoped();
      const nativeEvents = asyncEventStream();
      yield* Effect.addFinalizer(() => Effect.sync(() => nativeEvents.close()));
      const added: Array<unknown> = [];
      yield* McpProviderSessions.McpProviderSessions.use((sessions) =>
        sessions.set({
          environmentId: EnvironmentId.make("environment-opencode-mcp"),
          threadId: ThreadId.make("thread-opencode-mcp-exposure"),
          providerSessionId: "session-opencode-mcp-exposure",
          providerInstanceId: ProviderInstanceId.make("opencode-mcp-exposure"),
          endpoint: "http://t3.invalid/mcp",
          authorizationHeader: "Bearer t3-token",
          browserToolsAvailable: false,
        }),
      );
      yield* makeOpenCodeRuntimeHarness(
        "mcp-exposure",
        "ses_mcp",
        {
          event: { subscribe: async () => ({ stream: nativeEvents.stream }) },
          config: { get: async () => ({ data: OPEN_CODE_BARE_CONFIG }) },
          tool: { list: async () => ({ data: [] }) },
          session: {
            create: async () => ({ data: { id: "ses_mcp", time: { created: 1, updated: 1 } } }),
          },
          mcp: {
            status: async () => ({ data: { "t3-code": { status: "connected" } } }),
            add: async (input: unknown) => {
              added.push(input);
              return { data: true };
            },
          },
        },
        {},
        root,
        undefined,
        {
          exitCode: Effect.never,
          ...(additions === undefined
            ? {}
            : {
                bareAdditions: additions.map((addition) => ({
                  type: "mcp" as const,
                  server: "t3-code" as const,
                  ...addition,
                })),
              }),
        },
      );
      assert.deepStrictEqual(added, [
        {
          name: "t3-code",
          config: {
            type: "remote",
            url: "http://t3.invalid/mcp",
            headers: {
              Authorization: "Bearer t3-token",
              ...(deferred ? { "t3-tool-exposure": "deferred" } : {}),
            },
            oauth: false,
          },
        },
      ]);
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, layerSession))),
  );

  it.effect.each([
    "getaddrinfo ENOTFOUND api.provider.test",
    "connect ECONNRESET",
    "Invalid API key",
  ])("classifies session failure %s", (message) =>
    Effect.gen(function* () {
      const nativeEvents = asyncEventStream();
      const harness = yield* makeOpenCodeRuntimeHarness("network", "root", {
        event: { subscribe: async () => ({ stream: nativeEvents.stream }) },
        session: {
          create: async () => ({ data: { id: "root", time: { created: 1, updated: 1 } } }),
          promptAsync: async () => ({ data: true }),
        },
      });
      yield* harness.startTurn();
      const received = yield* harness.runtime.events.pipe(
        Stream.takeUntil((event) => event.type === "turn.terminal"),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* Effect.promise(() =>
        nativeEvents.push({
          type: "session.error",
          properties: { sessionID: "root", error: { name: "UnknownError", data: { message } } },
        }),
      );
      const terminal = (yield* Fiber.join(received)).find(
        (event) => event.type === "turn.terminal",
      );
      assert.equal(terminal?.status, "failed");
      assert.equal(
        terminal?.failure?.class,
        message === "Invalid API key" ? "provider_error" : "transport_error",
      );
      assert.equal(terminal?.failure?.retryable, message === "Invalid API key" ? null : true);
    }).pipe(Effect.provide(Layer.mergeAll(layerSession, FileSystem.layerNoop({}))), Effect.scoped),
  );
  it.effect.each([
    { name: "default build", interactionMode: "default", agent: undefined },
    { name: "inherited plan after build resume", interactionMode: "plan", agent: undefined },
    { name: "explicit plan", interactionMode: "default", agent: "plan" },
    { name: "unsupported explicit agent", interactionMode: "default", agent: "explore" },
  ] as const)("bare $name keeps the effective permissions before inference", (choice) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const nativeEvents = asyncEventStream();
      yield* Effect.addFinalizer(() => Effect.sync(() => nativeEvents.close()));
      const order: string[] = [];
      const permissions: Array<ReturnType<typeof openCodePermissionRules>> = [];
      let prompt: Record<string, unknown> | undefined;
      const native = { id: "bare-plan", directory: "/workspace", time: { created: 1, updated: 1 } };
      const opened = yield* makeOpenCodeRuntimeHarness(
        "bare-plan",
        native.id,
        {
          event: { subscribe: async () => ({ stream: nativeEvents.stream }) },
          config: { get: async () => ({ data: OPEN_CODE_BARE_CONFIG }) },
          mcp: { status: async () => ({ data: {} }) },
          tool: { list: async () => ({ data: [] }) },
          session: {
            create: async () => ({ data: native }),
            get: async () => ({ data: native }),
            update: async (input: { permission: ReturnType<typeof openCodePermissionRules> }) => {
              order.push("permissions");
              permissions.push(input.permission);
              return { data: native };
            },
            promptAsync: async (input: Record<string, unknown>) => {
              order.push("prompt");
              prompt = input;
              return {};
            },
          },
        },
        {},
        root,
        choice.agent,
      ).pipe(Effect.result);
      if (choice.agent === "explore") {
        assert.strictEqual(opened._tag, "Failure");
        if (opened._tag === "Failure")
          assert.include(
            makeProviderFailure({ cause: opened.failure }).message,
            "agent explore is unsupported",
          );
        assert.deepStrictEqual(order, []);
        return;
      }
      assert.strictEqual(opened._tag, "Success");
      if (opened._tag === "Failure") return;
      const h = opened.success;
      const resumed = yield* h.runtime.resumeThread({
        providerThread: h.providerThread,
        runtimePolicy: h.policy,
        modelSelection: {
          instanceId: ProviderInstanceId.make("opencode-bare-plan"),
          model: "anthropic/claude-sonnet",
        },
      });
      yield* h.startTurn("Only the task", resumed, {
        runtimePolicy: { ...h.policy, interactionMode: choice.interactionMode },
      });
      assert.equal(order.at(-1), "prompt");
      assert.strictEqual(
        permissions.at(-1)?.findLast((r) => r.permission === "edit" && r.pattern === "*")?.action,
        choice.agent === "plan" || choice.interactionMode === "plan" ? "deny" : "allow",
      );
      assert.strictEqual(
        prompt?.agent,
        choice.agent ?? (choice.interactionMode === "plan" ? "plan" : undefined),
      );
      assert.notProperty(prompt, "system");
      assert.deepStrictEqual(prompt?.parts, [{ type: "text", text: "Only the task" }]);
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, layerSession))),
  );

  it.effect("reports a background task child as pending work after the root turn settles", () =>
    Effect.gen(function* () {
      const nativeEvents = asyncEventStream();
      const push = (event: unknown) => Effect.promise(() => nativeEvents.push(event));
      const root = "ses_root";
      const child = "ses_child";
      let promptId = "";
      const harness = yield* makeOpenCodeRuntimeHarness("background-child", root, {
        event: { subscribe: async () => ({ stream: nativeEvents.stream }) },
        session: {
          create: async () => ({ data: { id: root, time: { created: 1, updated: 1 } } }),
          get: async () => ({
            data: { id: child, parentID: root, permission: [], time: { created: 2, updated: 2 } },
          }),
          update: async () => ({ data: { id: child, parentID: root } }),
          promptAsync: async (input: { messageID: string }) => {
            promptId = input.messageID;
            return { data: true };
          },
          abort: async () => ({ data: true }),
          children: async () => ({ data: [] }),
        },
      });
      const hasPendingBackgroundWork = harness.runtime.hasPendingBackgroundWork;
      if (hasPendingBackgroundWork === undefined) {
        return yield* Effect.die("OpenCode runtime must expose hasPendingBackgroundWork.");
      }
      const purpose = {
        version: 1,
        scope: {
          type: "single",
          reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 11 },
        },
        provenance: { type: "declared" },
      } as const;
      const captured: ProviderAdapter.ProviderAdapterEvent[] = [];
      const childInputSeen = yield* Deferred.make<void>();
      yield* harness.runtime.events.pipe(
        Stream.runForEach((event) =>
          Effect.gen(function* () {
            captured.push(event);
            if (
              event.type === "provider_turn.updated" &&
              event.providerTurn.nativeInputs?.some(
                (input) => input.nativeId === "msg_child_initial",
              )
            )
              yield* Deferred.succeed(childInputSeen, undefined);
          }),
        ),
        Effect.forkScoped,
      );
      yield* harness.startTurn("hello", harness.providerThread, { purpose });
      const terminal = yield* harness.runtime.events.pipe(
        Stream.filter((event) => event.type === "turn.terminal"),
        Stream.runHead,
        Effect.forkScoped,
      );
      const taskPart = (status: "running" | "completed") => ({
        type: "message.part.updated",
        properties: {
          sessionID: root,
          part: {
            id: "prt_task",
            sessionID: root,
            messageID: "msg_root_assistant",
            type: "tool",
            tool: "task",
            callID: "call_task",
            state: {
              status,
              input: {
                description: "Background sleep task",
                prompt: "sleep",
                subagent_type: "general",
              },
              title: "Background sleep task",
              metadata: { parentSessionId: root, sessionId: child, background: true },
              time: { start: 3, ...(status === "completed" ? { end: 3 } : {}) },
              ...(status === "completed" ? { output: "Background task started" } : {}),
            },
          },
        },
      });
      const status = (sessionID: string, type: "busy" | "idle") => ({
        type: "session.status",
        properties: { sessionID, status: { type } },
      });

      yield* push({
        type: "message.updated",
        properties: {
          sessionID: root,
          info: { id: promptId, sessionID: root, role: "user", time: { created: 1 } },
        },
      });
      yield* push(status(root, "busy"));
      yield* push(taskPart("running"));
      yield* push({
        type: "session.created",
        properties: {
          sessionID: child,
          info: { id: child, parentID: root, time: { created: 2, updated: 2 } },
        },
      });
      yield* push({
        type: "message.updated",
        properties: {
          sessionID: child,
          info: { id: "msg_child_initial", sessionID: child, role: "user", time: { created: 2 } },
        },
      });
      yield* Deferred.await(childInputSeen);
      yield* push(status(child, "busy"));
      yield* push(taskPart("completed"));
      yield* push(status(root, "idle"));
      assert.equal(Option.getOrUndefined(yield* Fiber.join(terminal))?.status, "completed");
      assert.isTrue(yield* hasPendingBackgroundWork, "the running child must pin idle release");

      yield* push(status(child, "idle"));
      yield* push({ type: "session.idle", properties: { sessionID: child } });
      assert.isFalse(yield* hasPendingBackgroundWork, "an idle child must not pin idle release");
      const nativeChild = captured.findLast((event) => event.type === "subagent.updated");
      assert.equal(nativeChild?.type, "subagent.updated");
      if (nativeChild?.type !== "subagent.updated") return;
      assert.deepEqual(nativeChild.subagent.nativeSegments?.[0]?.source, {
        type: "app_run",
        threadId: harness.threadId,
        runId: harness.runId,
      });
      assert.deepEqual(nativeChild.subagent.nativeSegments?.[0]?.purpose, purpose);
      assert.deepEqual(nativeChild.subagent.nativeSegments?.[0]?.boundary, {
        state: "native_input",
        nativeInputId: "msg_child_initial",
      });
      assert.equal(nativeChild.subagent.nativeSegments?.[0]?.usageFinality, "unreconciled");
      assert.isTrue(
        captured.some(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.nativeInputs?.some(
              (input) =>
                input.nativeId === promptId && input.validation === "opencode_admitted_message",
            ),
        ),
      );
    }).pipe(Effect.provide(Layer.mergeAll(layerSession, FileSystem.layerNoop({}))), Effect.scoped),
  );

  it.effect("adopts the handed-over provider thread identity on session create", () =>
    Effect.gen(function* () {
      let createCount = 0;
      const createInputs: Array<unknown> = [];
      const fakeClient = {
        event: {
          subscribe: async (_input?: unknown, options?: { readonly signal?: AbortSignal }) => ({
            stream: {
              [Symbol.asyncIterator]: () => ({
                next: () =>
                  new Promise<IteratorResult<never>>((resolve) => {
                    const done = () => resolve({ done: true, value: undefined });
                    if (options?.signal?.aborted) return done();
                    options?.signal?.addEventListener("abort", done, { once: true });
                  }),
              }),
            },
          }),
        },
        session: {
          create: async (input: unknown) => {
            createCount += 1;
            createInputs.push(input);
            return { data: { id: `ses_native_${createCount}`, time: { created: 1, updated: 1 } } };
          },
        },
      } as unknown as OpencodeClient;
      const unused = (operation: string) => () => Effect.die(`${operation} is not used`);
      let launchEnvironment: NodeJS.ProcessEnv | undefined;
      const runtime: OpenCodeRuntime.OpenCodeRuntime["Service"] = {
        startOpenCodeServerProcess: unused("startOpenCodeServerProcess"),
        connectToOpenCodeServer: ({ environment }) =>
          Effect.sync(() => {
            launchEnvironment = environment;
            return {
              url: "test://opencode",
              version: "test",
              exitCode: Effect.never,
              external: false,
            };
          }),
        runOpenCodeCommand: unused("runOpenCodeCommand"),
        createOpenCodeSdkClient: () => Effect.succeed(fakeClient),
        loadOpenCodeInventory: unused("loadOpenCodeInventory"),
        loadOpenCodeSkills: unused("loadOpenCodeSkills"),
      };
      const instanceId = ProviderInstanceId.make("opencode");
      const threadId = ThreadId.make("thread-opencode-adopt");
      const modelSelection = { instanceId, model: "default" };
      const adapter = yield* makeOpenCodeAdapter({
        instanceId,
        settings: OPENCODE_TEST_SETTINGS,
        environment: { PATH: "/fake/bin", T3CODE_THREAD_ID: "stale-parent-thread" },
      }).pipe(Effect.provideService(OpenCodeRuntime.OpenCodeRuntime, runtime));
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-opencode-adopt"),
        modelSelection,
        runtimePolicy: runtimePolicy("full-access"),
      });
      assert.equal(launchEnvironment?.T3CODE_THREAD_ID, threadId);
      assert.equal(launchEnvironment?.PATH, "/fake/bin");
      const now = yield* DateTime.now;
      const placeholder: OrchestrationV2ProviderThread = {
        id: ProviderThreadId.make("thread:provider:opencode:native-thread:pending:run:adopt:1"),
        driver: OPENCODE_PROVIDER,
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: threadId,
        ownerNodeId: null,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "not_loaded",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      };
      const adopted = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy: runtimePolicy("full-access"),
        existingProviderThread: placeholder,
      });
      assert.equal(adopted.id, placeholder.id);
      assert.equal(adopted.nativeThreadRef?.nativeId, "ses_native_1");
      const minted = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy: runtimePolicy("full-access"),
      });
      assert.notEqual(minted.id, placeholder.id);
      assert.equal(minted.nativeThreadRef?.nativeId, "ses_native_2");
      for (const input of createInputs) {
        assert.notProperty(input, "title");
      }
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          layerSession,
          NodeServices.layer,
          TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
          FileSystem.layerNoop({}),
        ),
      ),
    ),
  );

  it.effect.each([
    ["native-tail", "active-turn", "interrupt"],
    ["timeout", "active-turn", "interrupt"],
    ["native-tail", "attached-busy", "interrupt"],
    ["stale-idle-tail", "attached-busy", "interrupt"],
    ["timeout", "attached-busy", "interrupt"],
    ["native-tail", "related-busy", "interrupt"],
    ["abort-failure", "attached-busy", "cut-in-retry"],
    ["enumeration-failure", "attached-busy", "cut-in-retry"],
    ["enumeration-failure", "unobserved-child", "cut-in-retry"],
    ["sweep-timeout", "attached-busy", "cut-in-retry"],
    ["native-tail", "settled-root", "stop"],
    ["abort-failure", "attached-busy", "stop"],
    ["abort-failure", "attached-busy", "stop-tail"],
    ["enumeration-failure", "attached-busy", "stop"],
    ["sweep-timeout", "attached-busy", "stop"],
    ["abort-failure", "attached-busy", "interrupt"],
    ["abort-failure", "attached-busy", "cut-in-end"],
    ["enumeration-failure", "attached-busy", "cut-in-end"],
    ["sweep-timeout", "attached-busy", "cut-in-end"],
    ["abort-failure", "settled-root", "cut-in-retry"],
    ["abort-failure", "settled-root", "cut-in-end"],
    ["abort-failure", "attached-busy", "cut-in-stop"],
    ["enumeration-failure", "attached-busy", "cut-in-stop"],
  ] as const)(
    "keeps an interrupted root behind its aborted descendant (%s, %s, %s)",
    ([ending, admission, action]) =>
      Effect.gen(function* () {
        const nativeEvents = asyncEventStream();
        const push = (event: unknown) => Effect.promise(() => nativeEvents.push(event));
        let childAbortCalled = promiseGate<void>();
        const cleanupFailed = promiseGate<void>();
        const releaseChild = promiseGate<void>();
        const returned = yield* Deferred.make<void>();
        const rootRunning = yield* Deferred.make<ProviderTurnId>();
        const childRunning = yield* Deferred.make<void>();
        const rootTerminal = yield* Deferred.make<void>();
        const childTerminal = yield* Deferred.make<void>();
        const drained = yield* Deferred.make<void>();
        const events: ProviderAdapter.ProviderAdapterEvent[] = [];
        const root = "ses_interrupt_root";
        const child = "ses_interrupt_child";
        let promptId = "";
        let finished = false;
        let childStarted = false;
        let childOutputSent = false;
        let draining = false;
        let enumerations = 0;
        let rootAborts = 0;
        let childAborts = 0;
        let childAbortSignal: AbortSignal | undefined;
        const cleanupFails =
          ending === "abort-failure" ||
          ending === "enumeration-failure" ||
          ending === "sweep-timeout";
        const cutIn = action.startsWith("cut-in");
        const failureAttempts = action === "cut-in-end" ? 5 : 1;
        const childStatus = cleanupFails && action !== "cut-in-retry" ? "completed" : "interrupted";
        const status = (sessionID: string, type: "busy" | "idle") => ({
          type: "session.status",
          properties: { sessionID, status: { type } },
        });
        const childTool = (toolStatus: "running" | "completed") => ({
          type: "message.part.updated",
          properties: {
            sessionID: child,
            part: {
              id: "prt_child_command",
              sessionID: child,
              messageID: "msg_child_assistant",
              type: "tool",
              tool: "bash",
              callID: "call_child_command",
              state: {
                status: toolStatus,
                input: { command: "sleep 20" },
                title: "Held child command",
                metadata: {},
                time: { start: 3, ...(toolStatus === "completed" ? { end: 4 } : {}) },
                ...(toolStatus === "completed" ? { output: "CHILD_PARTIAL" } : {}),
              },
            },
          },
        });
        const task = (attached: boolean) => ({
          type: "message.part.updated",
          properties: {
            sessionID: root,
            part: {
              id: "prt_task",
              sessionID: root,
              messageID: "msg_root_assistant",
              type: "tool",
              tool: "task",
              callID: "call_task",
              state: {
                status: "running",
                input: { description: "Held child", prompt: "sleep", subagent_type: "general" },
                title: "Held child",
                metadata: attached ? { parentSessionId: root, sessionId: child } : {},
                time: { start: 2 },
              },
            },
          },
        });
        const admitChild = async () => {
          if (childStarted) return;
          await nativeEvents.push({
            type: "message.updated",
            properties: {
              sessionID: child,
              info: { id: "msg_child_user", sessionID: child, role: "user", time: { created: 2 } },
            },
          });
          await nativeEvents.push({
            type: "message.updated",
            properties: {
              sessionID: child,
              info: {
                id: "msg_child_assistant",
                parentID: "msg_child_user",
                sessionID: child,
                role: "assistant",
                time: { created: 3 },
              },
            },
          });
          await nativeEvents.push(childTool("running"));
          childStarted = true;
        };
        const completeChildTool = async () => {
          if (childOutputSent) return;
          await nativeEvents.push(childTool("completed"));
          childOutputSent = true;
        };
        const harness = yield* makeOpenCodeRuntimeHarness(
          `${ending}-${admission}-${action}`,
          root,
          {
            event: { subscribe: async () => ({ stream: nativeEvents.stream }) },
            session: {
              create: async () => ({ data: { id: root, time: { created: 1, updated: 1 } } }),
              get: async () => ({
                data: {
                  id: child,
                  parentID: root,
                  permission: [],
                  time: { created: 2, updated: 2 },
                },
              }),
              update: async () => ({ data: { id: child, parentID: root } }),
              messages: async () => ({ data: [] }),
              children: async ({ sessionID }: { sessionID: string }) => {
                if (sessionID !== root || finished) return { data: [] };
                enumerations += 1;
                if (
                  ending === "enumeration-failure" &&
                  (enumerations <= failureAttempts || action === "cut-in-stop")
                ) {
                  cleanupFailed.resolve();
                  throw new Error("cannot enumerate descendants");
                }
                // Cleanup retry must still reach a previously attempted session
                // even if the next listing no longer returns it.
                if (ending === "abort-failure" && enumerations > 1) return { data: [] };
                if (admission === "related-busy" || admission === "unobserved-child") {
                  await nativeEvents.push(task(true));
                }
                return { data: [{ id: child }] };
              },
              promptAsync: async (input: { messageID: string }) => {
                promptId = input.messageID;
                return { data: true };
              },
              abort: async (
                { sessionID }: { sessionID: string },
                options: { signal: AbortSignal },
              ) => {
                if (finished) return { data: true };
                if (sessionID === root) {
                  rootAborts += 1;
                  await nativeEvents.push(status(root, "idle"));
                } else {
                  childAborts += 1;
                  childAbortSignal = options.signal;
                  childAbortCalled.resolve();
                  if (
                    ending === "abort-failure" &&
                    (childAborts <= failureAttempts || action === "cut-in-stop")
                  ) {
                    cleanupFailed.resolve();
                    throw { status: 500 };
                  }
                  if (ending === "sweep-timeout" && childAborts <= failureAttempts)
                    return new Promise(() => {});
                  if (ending !== "timeout" && ending !== "stale-idle-tail") {
                    await releaseChild.promise;
                    if (!finished) {
                      await admitChild();
                      await completeChildTool();
                      await nativeEvents.push(status(child, "idle"));
                    }
                  }
                }
                return { data: true };
              },
            },
          },
        );
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            finished = true;
            releaseChild.resolve();
            nativeEvents.close();
          }),
        );
        // The root's turns as this test's own reader of the events saw them.
        const latestRootTurn = () =>
          events
            .flatMap((event) =>
              event.type === "provider_turn.updated" &&
              event.providerTurn.providerThreadId === harness.providerThread.id
                ? [event.providerTurn]
                : [],
            )
            .at(-1);
        yield* harness.runtime.events.pipe(
          Stream.runForEach((event) =>
            Effect.gen(function* () {
              events.push(event);
              if (
                draining &&
                event.type === "provider_thread.updated" &&
                event.providerThread.id === harness.providerThread.id
              )
                yield* Deferred.succeed(drained, undefined);
              if (event.type === "turn.terminal") yield* Deferred.succeed(rootTerminal, undefined);
              if (
                event.type === "provider_turn.updated" &&
                event.providerTurn.runAttemptId !== null &&
                event.providerTurn.status === "running"
              )
                yield* Deferred.succeed(rootRunning, event.providerTurn.id);
              if (
                event.type === "provider_turn.updated" &&
                event.providerTurn.runAttemptId === null &&
                event.providerTurn.status === "running"
              )
                yield* Deferred.succeed(childRunning, undefined);
              if (
                event.type === "provider_turn.updated" &&
                event.providerTurn.runAttemptId === null &&
                event.providerTurn.status !== "running"
              )
                yield* Deferred.succeed(childTerminal, undefined);
            }),
          ),
          Effect.forkScoped,
        );
        yield* harness.startTurn();
        yield* push({
          type: "message.updated",
          properties: {
            sessionID: root,
            info: { id: promptId, sessionID: root, role: "user", time: { created: 1 } },
          },
        });
        yield* push(status(root, "busy"));
        if (admission !== "unobserved-child") yield* push(task(admission !== "related-busy"));
        if (admission === "related-busy")
          yield* push({
            type: "session.created",
            properties: { info: { id: child, parentID: root } },
          });
        if (admission !== "unobserved-child") {
          yield* push(status(child, ending === "stale-idle-tail" ? "idle" : "busy"));
        }
        if (admission === "active-turn") {
          yield* Effect.promise(admitChild);
          yield* Deferred.await(childRunning);
        }
        if (admission === "settled-root") {
          yield* push(status(root, "idle"));
          yield* Deferred.await(rootTerminal);
        }
        const providerTurnId = yield* Deferred.await(rootRunning);
        const interruptInput = {
          providerThread: harness.providerThread,
          providerTurnId,
          ...(action !== "interrupt" ? { requestRuntimeRestart: true } : {}),
          ...(cutIn ? { replacementFollows: true as const } : {}),
        };
        const rootIsHeld = () =>
          Effect.gen(function* () {
            assert.equal(
              latestRootTurn()?.status,
              admission === "settled-root" ? "completed" : "running",
              "cleanup failure must not end the captured root",
            );
            if (admission !== "settled-root") assert.isFalse(yield* Deferred.isDone(rootTerminal));
            assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
            assert.isTrue(
              Exit.isFailure(yield* Effect.exit(harness.startTurn("must wait for cleanup"))),
              "an interruption blocks start even when its root already completed",
            );
          });
        const failedCleanup = (replacementFollows: true | undefined) =>
          Effect.gen(function* () {
            childAbortCalled = promiseGate<void>();
            const failedReturned = yield* Deferred.make<void>();
            const failedStop = yield* harness.runtime
              .interruptTurn({
                providerThread: harness.providerThread,
                providerTurnId,
                ...(action !== "interrupt" ? { requestRuntimeRestart: true } : {}),
                ...(replacementFollows ? { replacementFollows } : {}),
              })
              .pipe(
                Effect.result,
                Effect.tap(() => Deferred.succeed(failedReturned, undefined)),
                Effect.forkScoped,
              );
            if (ending === "sweep-timeout") {
              yield* Effect.promise(() => childAbortCalled.promise);
              yield* TestClock.adjust("15 seconds");
            } else yield* Effect.promise(() => cleanupFailed.promise);
            if (replacementFollows === undefined) {
              yield* TestClock.adjust("9999 millis");
              assert.isFalse(
                yield* Deferred.isDone(failedReturned),
                "ordinary Stop waits for the bounded native tail before reporting cleanup failure",
              );
              yield* rootIsHeld();
              if (action === "stop-tail") {
                yield* Effect.promise(admitChild);
                yield* Deferred.await(childRunning);
                yield* Effect.promise(completeChildTool);
                yield* push(status(child, "idle"));
                yield* Deferred.await(childTerminal);
              } else yield* TestClock.adjust("1 millis");
            }
            const failure = yield* Fiber.join(failedStop);
            assert.equal(failure._tag, "Failure");
            if (failure._tag === "Failure")
              assert.equal(failure.failure._tag, "ProviderAdapterInterruptError");
            if (ending === "sweep-timeout") assert.isTrue(childAbortSignal?.aborted);
          });
        if (cleanupFails) {
          for (let attempt = 0; attempt < failureAttempts; attempt += 1) {
            yield* failedCleanup(cutIn ? true : undefined);
            if (cutIn) yield* rootIsHeld();
          }
          if (admission === "unobserved-child") {
            yield* push(task(true));
            yield* push(status(child, "busy"));
          }
          yield* Effect.promise(admitChild);
          yield* Deferred.await(childRunning);
          yield* Effect.promise(completeChildTool);
          yield* push(status(root, "idle"));
          if (cutIn) yield* rootIsHeld();
          if (action === "cut-in-stop") yield* failedCleanup(undefined);
          if (action !== "cut-in-retry") {
            if (action !== "cut-in-end") {
              assert.equal(
                latestRootTurn()?.status,
                "interrupted",
                "Stop releases the root on cleanup failure",
              );
              if (action !== "stop-tail") {
                assert.isTrue(
                  yield* harness.runtime.hasPendingBackgroundWork!,
                  "unconfirmed busy work stays pending after Stop",
                );
                assert.isFalse(
                  yield* Deferred.isDone(childTerminal),
                  "Stop does not invent an end for an unreached child",
                );
              }
            }
            yield* push(status(child, "idle"));
            yield* Deferred.await(childTerminal);
            if (
              action === "cut-in-end" &&
              (ending === "enumeration-failure" || ending === "sweep-timeout")
            ) {
              // A known child's end cannot confirm an unread part of the native
              // session tree. A later Stop retries discovery before release.
              yield* rootIsHeld();
              yield* Effect.sync(() => releaseChild.resolve());
              yield* harness.runtime.interruptTurn({
                providerThread: harness.providerThread,
                providerTurnId,
                requestRuntimeRestart: true,
              });
            }
            // The root's terminal turn update reaches this reader before its turn.terminal.
            if (admission !== "settled-root") yield* Deferred.await(rootTerminal);
            assert.equal(
              latestRootTurn()?.status,
              admission === "settled-root" ? "completed" : "interrupted",
              "the native child end releases the retained root without another interrupt call",
            );
            assert.isFalse(
              yield* harness.runtime.hasPendingBackgroundWork!,
              "native completion releases the retry hold after the final failure",
            );
          }
        }
        if (!cleanupFails || action === "cut-in-retry") {
          const interrupt = yield* harness.runtime.interruptTurn(interruptInput).pipe(
            Effect.tap(() => Deferred.succeed(returned, undefined)),
            Effect.forkScoped,
          );
          yield* Effect.promise(() => childAbortCalled.promise);
          if (admission !== "settled-root") {
            assert.equal(
              latestRootTurn()?.status,
              "running",
              "root idle must wait for the aborted native id",
            );
          }
          if (ending === "stale-idle-tail") {
            // The HTTP abort acknowledges before SSE delivers this child's
            // current turn. Its earlier idle is not an acknowledgement for it.
            yield* TestClock.adjust("9999 millis");
            assert.isFalse(yield* Deferred.isDone(returned), "old idle cannot release a new abort");
            yield* Effect.promise(admitChild);
            yield* Effect.promise(completeChildTool);
            yield* push(status(child, "idle"));
          } else if (ending !== "timeout") yield* Effect.sync(() => releaseChild.resolve());
          else {
            yield* TestClock.adjust("9999 millis");
            assert.isFalse(yield* Deferred.isDone(returned), "the child wait has not elapsed");
            yield* TestClock.adjust("1 millis");
          }
          yield* Fiber.join(interrupt);
        }
        if (ending === "timeout" && admission === "attached-busy") {
          // There was no child turn to settle locally, but the actual aborted id
          // must still hold the root until the bound.
          assert.isFalse(yield* Deferred.isDone(childRunning));
        } else yield* Deferred.await(childTerminal);
        yield* Deferred.await(rootTerminal);
        yield* push({ type: "session.idle", properties: { sessionID: root } });
        draining = true;
        yield* push(status(root, "busy"));
        yield* Deferred.await(drained);
        const terminalIndex = events.findIndex((event) => event.type === "turn.terminal");
        const childTurns = events.filter(
          (event) =>
            event.type === "provider_turn.updated" &&
            event.providerTurn.runAttemptId === null &&
            event.providerTurn.status !== "running",
        );
        assert.equal(
          rootAborts,
          admission === "settled-root" ? 0 : 1,
          "a retained retry must not re-abort the root",
        );
        assert.equal(
          childAborts,
          ending === "enumeration-failure"
            ? action === "cut-in-retry" || action === "cut-in-end"
              ? 1
              : 0
            : cleanupFails
              ? action === "cut-in-end"
                ? failureAttempts + (ending === "sweep-timeout" ? 1 : 0)
                : action === "cut-in-retry" || action === "cut-in-stop"
                  ? 2
                  : 1
              : 1,
        );
        assert.lengthOf(childTurns, ending === "timeout" && admission === "attached-busy" ? 0 : 1);
        if (childTurns.length > 0) {
          const childEndIndex = events.findIndex((event) => event === childTurns[0]);
          if (
            admission !== "settled-root" &&
            (!cleanupFails ||
              action === "cut-in-retry" ||
              action === "cut-in-end" ||
              action === "stop-tail")
          )
            assert.isBelow(childEndIndex, terminalIndex);
          assert.equal(
            childTurns[0]?.type === "provider_turn.updated" && childTurns[0].providerTurn.status,
            childStatus,
          );
        }
        if (action === "cut-in-retry" || action === "cut-in-end") {
          const taskEnds = events.filter(
            (event) =>
              event.type === "subagent.updated" &&
              event.subagent.nativeTaskRef?.nativeId === "prt_task" &&
              event.subagent.status === childStatus,
          );
          assert.lengthOf(taskEnds, 1, "a stopped cohort must release its original task row once");
          if (admission !== "settled-root")
            assert.isBelow(events.indexOf(taskEnds[0]!), terminalIndex);
        }
        if (ending !== "timeout") {
          const toolEndIndex = events.findIndex(
            (event) =>
              event.type === "turn_item.updated" &&
              event.turnItem.type === "command_execution" &&
              event.turnItem.output === "CHILD_PARTIAL" &&
              event.turnItem.status === "completed",
          );
          assert.isAtLeast(toolEndIndex, 0);
          const childNodeEndIndex = events.findIndex(
            (event) =>
              event.type === "node.updated" &&
              event.node.kind === "root_turn" &&
              event.node.status === childStatus,
          );
          assert.isBelow(toolEndIndex, childNodeEndIndex);
          if (
            admission !== "settled-root" &&
            (!cleanupFails ||
              action === "cut-in-retry" ||
              action === "cut-in-end" ||
              action === "stop-tail")
          )
            assert.isBelow(childNodeEndIndex, terminalIndex);
          assert.lengthOf(
            events.filter(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "command_execution" &&
                event.turnItem.output === "CHILD_PARTIAL",
            ),
            1,
          );
        }
        assert.lengthOf(
          events.filter((event) => event.type === "turn.terminal"),
          1,
        );
        if (cleanupFails) yield* harness.startTurn("cleanup succeeded; accept the next turn");
      }).pipe(
        Effect.provide(Layer.mergeAll(layerSession, FileSystem.layerNoop({}))),
        Effect.scoped,
      ),
  );
});
