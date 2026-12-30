import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as DocumentText from "../../provider/DocumentText.ts";
import { assert, beforeAll, describe, it } from "@effect/vitest";
import { CheckpointId, ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { GrokSettings } from "@t3tools/provider-grok/settings";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpProtocol from "effect-acp/protocol";
import type * as EffectAcpSchema from "effect-acp/compat";

import { writeFakeCli } from "@t3tools/provider-testing/fakeCli";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import {
  extractXAiAcpSubagentUpdate,
  makeGrokAdapterV2,
  makeXAiPromptCompletionRuntime,
  makeGrokAcpAdapterFlavor,
  normalizeXAiAcpToolCallState,
  registerXAiBackgroundTaskTracking,
} from "@t3tools/provider-grok/testing";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { makeTurnInput } from "./AcpAdapter.testkit.ts";
import type * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import {
  AcpProviderCapabilities,
  acpScopedNativeId,
  acpPostSettleWakeEvidence,
  makeAcpAdapter,
  type AcpAdapterFlavor,
  type AcpAdapterRuntimeInput,
} from "@t3tools/provider-acp/server/adapter";

const DEFAULT_GROK_SETTINGS = Schema.decodeSync(GrokSettings)({});
const layerHost = TestProviderHost.layer().pipe(
  Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const layerTest = Layer.mergeAll(
  DocumentText.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  layerHost,
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));
// Node spends ~0.5s loading the agent scripts' TypeScript module graph on every spawn;
// a bundle built once per file starts in ~0.15s. Tests still talk to a real subprocess.
const bundledAgents = Deferred.makeUnsafe<{
  readonly mock: string;
  readonly replay: string;
  readonly compileCache: string;
}>();
const bundledMockAgentPath = Deferred.await(bundledAgents).pipe(
  Effect.map((agents) => agents.mock),
);
const bundleAgents = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const outDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-acp-agents-" });
  const input = {
    mock: yield* path.fromFileUrl(new URL("../../../scripts/acp-mock-agent.ts", import.meta.url)),
    replay: yield* path.fromFileUrl(
      new URL("../../../scripts/acp-replay-agent.ts", import.meta.url),
    ),
  };
  const { build } = yield* Effect.promise(() => import("vite-plus"));
  yield* Effect.promise(() =>
    build({
      configFile: false,
      logLevel: "silent",
      root: path.dirname(input.mock),
      ssr: { noExternal: true },
      build: {
        ssr: true,
        outDir,
        rollupOptions: { input, output: { format: "es", entryFileNames: "[name].mjs" } },
      },
    }),
  );
  yield* Deferred.succeed(bundledAgents, {
    mock: path.join(outDir, "mock.mjs"),
    replay: path.join(outDir, "replay.mjs"),
    compileCache: path.join(outDir, "compile-cache"),
  });
}).pipe(Effect.provide(NodeServices.layer));

const ACP_TEST_DRIVER = ProviderDriverKind.make("acp-test");
const decodeGrokSettings = Schema.decodeEffect(GrokSettings);
const decodeUnknownJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

function makeMockRuntime(input: {
  readonly childProcessSpawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  readonly mockAgentPath: string;
  readonly environment?:
    | Readonly<Record<string, string>>
    | ((runtimeOrdinal: number) => Readonly<Record<string, string>>);
  readonly protocolEvents?: Queue.Queue<EffectAcpProtocol.AcpProtocolLogEvent>;
  readonly acceptsUnadvertisedHttpMcp?: boolean;
  readonly cancelBehavior?: AcpSessionRuntime.AcpSessionRuntimeOptions["cancelBehavior"];
  // Also opts into replay-idle readiness, which runtimes leave off by default.
  readonly sessionLoadReplayIdleGap?: Duration.Input;
  readonly ownDescendantProcessGroups?: boolean;
  readonly ownDetachedProcessGroup?: boolean;
  readonly processGroupPlatform?: NodeJS.Platform;
  readonly processGroupTerminationGrace?: Duration.Input;
  readonly linuxCgroupController?: AcpSessionRuntime.AcpSessionRuntimeOptions["linuxCgroupController"];
  readonly posixProcessTreeController?: AcpSessionRuntime.AcpSessionRuntimeOptions["posixProcessTreeController"];
  readonly windowsProcessTreeTerminator?: AcpSessionRuntime.AcpSessionRuntimeOptions["windowsProcessTreeTerminator"];
  readonly wrapCancel?: (
    cancel: AcpSessionRuntime.AcpSessionRuntime["Service"]["cancel"],
  ) => AcpSessionRuntime.AcpSessionRuntime["Service"]["cancel"];
  readonly wrapOutgoingResponse?: (
    onOutgoingResponse: NonNullable<AcpAdapterRuntimeInput["onOutgoingResponse"]>,
  ) => NonNullable<AcpAdapterRuntimeInput["onOutgoingResponse"]>;
  readonly wrapRuntime?: (
    runtime: AcpSessionRuntime.AcpSessionRuntime["Service"],
    runtimeOrdinal: number,
  ) => AcpSessionRuntime.AcpSessionRuntime["Service"];
}): AcpAdapterFlavor["makeRuntime"] {
  let runtimeOrdinal = 0;
  return (runtimeInput) =>
    Effect.gen(function* () {
      runtimeOrdinal += 1;
      const protocolEvents = input.protocolEvents;
      const protocolLogging =
        protocolEvents === undefined
          ? runtimeInput.protocolLogging
          : {
              ...runtimeInput.protocolLogging,
              logIncoming: true,
              logOutgoing: true,
              logger: (event: EffectAcpProtocol.AcpProtocolLogEvent) =>
                Queue.offer(protocolEvents, event).pipe(
                  Effect.andThen(runtimeInput.protocolLogging.logger?.(event) ?? Effect.void),
                  Effect.asVoid,
                ),
            };
      const context = yield* Layer.build(
        AcpSessionRuntime.layer({
          ...runtimeInput,
          ...(input.acceptsUnadvertisedHttpMcp === undefined
            ? {}
            : { acceptsUnadvertisedHttpMcp: input.acceptsUnadvertisedHttpMcp }),
          ...(input.cancelBehavior === undefined ? {} : { cancelBehavior: input.cancelBehavior }),
          ...(input.sessionLoadReplayIdleGap === undefined
            ? {}
            : {
                sessionLoadReplayIdleGap: input.sessionLoadReplayIdleGap,
                sessionLoadReplayIdleReadiness: true,
              }),
          ...(input.ownDetachedProcessGroup === undefined
            ? {}
            : { ownDetachedProcessGroup: input.ownDetachedProcessGroup }),
          ...(input.ownDescendantProcessGroups === undefined
            ? {}
            : { ownDescendantProcessGroups: input.ownDescendantProcessGroups }),
          ...(input.ownDetachedProcessGroup === true
            ? { processGroupPlatform: input.processGroupPlatform ?? "linux" }
            : {}),
          ...(input.processGroupTerminationGrace === undefined
            ? {}
            : { processGroupTerminationGrace: input.processGroupTerminationGrace }),
          ...(input.linuxCgroupController === undefined
            ? {}
            : { linuxCgroupController: input.linuxCgroupController }),
          ...(input.posixProcessTreeController === undefined
            ? {}
            : { posixProcessTreeController: input.posixProcessTreeController }),
          ...(input.windowsProcessTreeTerminator === undefined
            ? {}
            : { windowsProcessTreeTerminator: input.windowsProcessTreeTerminator }),
          protocolLogging,
          spawn: {
            command: process.execPath,
            args: [input.mockAgentPath],
            cwd: runtimeInput.cwd,
            env: {
              T3_ACP_SESSION_LIFECYCLE: "1",
              NODE_COMPILE_CACHE: (yield* Deferred.await(bundledAgents)).compileCache,
              ...(typeof input.environment === "function"
                ? input.environment(runtimeOrdinal)
                : input.environment),
            },
          },
          authMethodId: "test",
          ...(input.wrapOutgoingResponse === undefined ||
          runtimeInput.onOutgoingResponse === undefined
            ? {}
            : {
                onOutgoingResponse: input.wrapOutgoingResponse(runtimeInput.onOutgoingResponse),
              }),
        }).pipe(
          Layer.provide(
            Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, input.childProcessSpawner),
          ),
        ),
      );
      const runtime = yield* Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(
        Effect.provide(context),
      );
      const wrapped = {
        ...runtime,
        ...(input.wrapCancel === undefined ? {} : { cancel: input.wrapCancel(runtime.cancel) }),
      };
      return input.wrapRuntime?.(wrapped, runtimeOrdinal) ?? wrapped;
    });
}

function rawProtocolMethod(event: EffectAcpProtocol.AcpProtocolLogEvent): string | undefined {
  if (event.stage !== "raw" || typeof event.payload !== "string") return undefined;
  for (const line of event.payload.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    const decoded = Option.getOrUndefined(decodeUnknownJson(trimmed));
    if (typeof decoded === "object" && decoded !== null && "method" in decoded) {
      const method = (decoded as { readonly method?: unknown }).method;
      if (typeof method === "string") return method;
    }
  }
  return undefined;
}

function rawProtocolRequest(
  event: EffectAcpProtocol.AcpProtocolLogEvent,
): { readonly method?: unknown; readonly params?: unknown } | undefined {
  if (event.stage !== "raw" || typeof event.payload !== "string") return undefined;
  for (const line of event.payload.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    const decoded = Option.getOrUndefined(decodeUnknownJson(trimmed));
    if (typeof decoded === "object" && decoded !== null && "method" in decoded) {
      return decoded;
    }
  }
  return undefined;
}

function rawProtocolRequestParam(
  event: EffectAcpProtocol.AcpProtocolLogEvent,
  key: string,
): unknown {
  const params = rawProtocolRequest(event)?.params;
  return typeof params === "object" && params !== null ? Reflect.get(params, key) : undefined;
}

function rawProtocolPromptTextBlocks(
  event: EffectAcpProtocol.AcpProtocolLogEvent,
): Array<{ type: "text"; text: string }> {
  const prompt = rawProtocolRequestParam(event, "prompt");
  if (!Array.isArray(prompt)) return [];
  return prompt.flatMap((block) =>
    typeof block === "object" &&
    block !== null &&
    Reflect.get(block, "type") === "text" &&
    typeof Reflect.get(block, "text") === "string"
      ? [{ type: "text" as const, text: Reflect.get(block, "text") as string }]
      : [],
  );
}

/** Submits like the web and mobile clients: an option's `value`, else its label. */
describe("AcpAdapter (fork)", () => {
  beforeAll(() => bundleAgents);

  it.live.each(["ENOTFOUND", "ECONNREFUSED", "Internal error"])(
    "shared ACP adapter used by Antigravity classifies %s",
    (diagnostic) =>
      Effect.gen(function* () {
        const instanceId = ProviderInstanceId.make("antigravity-network");
        const threadId = ThreadId.make("antigravity-network");
        const adapter = yield* makeAcpAdapter({
          instanceId,
          selfInvocation: yield* resolveSelfInvocation(),
          flavor: {
            driver: ProviderDriverKind.make("antigravity"),
            capabilities: AcpProviderCapabilities,
            makeRuntime: makeMockRuntime({
              childProcessSpawner: yield* ChildProcessSpawner.ChildProcessSpawner,
              mockAgentPath: yield* bundledMockAgentPath,
              wrapRuntime: (runtime) => ({
                ...runtime,
                prompt: () =>
                  Effect.fail(
                    new EffectAcpErrors.AcpRequestError({ code: -32603, errorMessage: diagnostic }),
                  ),
              }),
            }),
          },
        });
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const modelSelection = { instanceId, model: "default" };
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("antigravity-network"),
          modelSelection,
          runtimePolicy: policy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy: policy,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy: policy,
            now: yield* DateTime.now,
          }),
        );
        const events = yield* runtime.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        );
        const terminal = events.find((event) => event.type === "turn.terminal");
        assert.equal(terminal?.status, "failed");
        assert.equal(
          terminal?.failure?.class,
          diagnostic === "Internal error" ? "provider_error" : "transport_error",
        );
        assert.equal(terminal?.failure?.retryable, diagnostic === "Internal error" ? null : true);
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live.each([false, true])(
    "persists Grok's capability-gated root echo through the native wire, bare=%s",
    (bare) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.makeTempDirectoryScoped();
        yield* fs.makeDirectory(`${root}/native`);
        yield* fs.writeFileString(`${root}/native/auth.json`, "FAKE_TEST_AUTH");
        const binary = writeFakeCli({
          directory: root,
          name: "grok-root-echo",
          source: `
            import { writeFileSync } from "node:fs";
            import { createInterface } from "node:readline";
            if (process.argv.includes("inspect")) {
              console.log(JSON.stringify({ skills: [], plugins: [], hooks: [] }));
              process.exit(0);
            }
            writeFileSync("thread-id", process.env.T3CODE_THREAD_ID ?? "");
            const send = (frame) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...frame }) + "\\n");
            const update = (sessionId, meta) => send({ method: "session/update", params: {
              sessionId,
              update: {
                sessionUpdate: "user_message_chunk",
                content: { type: "text", text: "Native input identity." },
                _meta: { modelId: "grok-4.7-build-fast", ...meta },
              },
              _meta: { eventId: sessionId + "-2", agentTimestampMs: 1792036514092 },
            } });
            let echo = false;
            for await (const line of createInterface({ input: process.stdin })) {
              const request = JSON.parse(line);
              if (request.id === undefined) continue;
              let result = {};
              if (request.method === "initialize") {
                echo = request.params.clientCapabilities?._meta?.["x.ai/userMessageEcho"] === true;
                result = { protocolVersion: 1, agentCapabilities: {} };
              } else if (request.method === "session/new") {
                result = { sessionId: "native-root" };
                send({ method: "session/update", params: {
                  sessionId: "native-root",
                  update: {
                    sessionUpdate: "available_commands_update",
                    availableCommands: ["compact", "always-approve", "context", "plugins", "reload-plugins", "session-info", "feedback"].map(name => ({ name, description: name })),
                    _meta: { tools: ["run_terminal_command", "read_file", "search_replace", "list_dir", "grep", "write"] },
                  },
                } });
              } else if (request.method === "session/prompt") {
                // Grok persists every input, but broadcasts it only when the client opts in.
                if (echo) {
                  update("native-child", { promptIndex: 99 });
                  update("native-root", { promptIndex: 98, syntheticPrompt: true });
                  update("native-root", { promptIndex: 97, hideFromScrollback: true });
                  update("native-root", { promptIndex: 0 });
                  update("native-root", { promptIndex: 0 });
                }
                send({ method: "session/update", params: {
                  sessionId: "native-root",
                  update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Done." } },
                } });
                result = { stopReason: "end_turn" };
              }
              send({ id: request.id, result });
            }
          `,
        });
        const instanceId = ProviderInstanceId.make("grok-wire-input");
        const adapter = yield* makeGrokAdapterV2({
          instanceId,
          settings: { ...DEFAULT_GROK_SETTINGS, binaryPath: binary },
          environment: {
            HOME: root,
            T3CODE_THREAD_ID: "stale-parent-thread",
            GROK_HOME: `${root}/native`,
            PATH: (yield* HostProcess.Environment).PATH,
          },
          hostPlatform: yield* HostProcess.Platform,
          selfInvocation: yield* resolveSelfInvocation(),
        });
        const threadId = ThreadId.make(`grok-wire-input-${bare}`);
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: root,
          ...(bare ? { bare: { additions: [] } } : {}),
        });
        const selection = { instanceId, model: "grok-build" };
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(`grok-wire-input-${bare}`),
          modelSelection: selection,
          runtimePolicy: policy,
        });
        if (bare) assert.equal(yield* fs.readFileString(`${root}/thread-id`), threadId);
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy: policy,
            modelSelection: selection,
            now: yield* DateTime.now,
            ordinal: 23,
            messageCreatedBy: bare ? "agent" : "user",
            messageCreationSource: bare ? "mcp" : "web",
          }),
        );
        const events = yield* runtime.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        );
        const turns = events.flatMap((event) =>
          event.type === "provider_turn.updated" ? [event.providerTurn] : [],
        );
        assert.equal(turns.at(-1)?.status, "completed");
        assert.deepEqual(turns.at(-1)?.nativeTurnRef, {
          driver: ProviderDriverKind.make("grok"),
          nativeId: "prompt:0",
          strength: "strong",
        });
        assert.equal(turns.at(-1)?.id, turns[0]?.id);
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live.each([
    { createdBy: "user", promptIndex: 0 },
    { createdBy: "agent", promptIndex: 7 },
    { createdBy: "user", promptIndex: undefined },
  ] as const)(
    "retains Grok's reported native promptIndex without ordinal inference: %s",
    ({ createdBy, promptIndex }) =>
      Effect.gen(function* () {
        type Runtime = AcpSessionRuntime.AcpSessionRuntime["Service"];
        let handler: Parameters<Runtime["handleSessionUpdate"]>[0] | undefined;
        const instanceId = ProviderInstanceId.make("grok-native-input");
        const adapter = yield* makeGrokAdapterV2({
          instanceId,
          settings: DEFAULT_GROK_SETTINGS,
          environment: {},
          hostPlatform: yield* HostProcess.Platform,
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: makeMockRuntime({
            childProcessSpawner: yield* ChildProcessSpawner.ChildProcessSpawner,
            mockAgentPath: yield* (yield* Path.Path).fromFileUrl(
              new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
            ),
            wrapRuntime: (runtime) => ({
              ...runtime,
              handleSessionUpdate: (next) =>
                Effect.sync(() => {
                  handler = next;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(next))),
              prompt: () =>
                Effect.gen(function* () {
                  const echo = (sessionId: string, index: number | string | undefined, meta = {}) =>
                    handler!({
                      sessionId,
                      update: {
                        sessionUpdate: "user_message_chunk",
                        content: { type: "text", text: "Native input identity." },
                        _meta: {
                          modelId: "grok-4.6",
                          ...(index === undefined ? {} : { promptIndex: index }),
                          ...meta,
                        },
                      },
                    });
                  yield* echo("child-session", 99);
                  yield* echo("mock-session-1", 98, {
                    syntheticPrompt: true,
                    hideFromScrollback: true,
                  });
                  yield* echo("mock-session-1", "7");
                  yield* echo("mock-session-1", -1);
                  yield* echo("mock-session-1", 1.5);
                  yield* echo("mock-session-1", promptIndex);
                  yield* echo("mock-session-1", promptIndex); // Repeated chunks belong to the same native input.
                  yield* echo("mock-session-1", 8, { syntheticPrompt: true });
                  return { stopReason: "end_turn" as const };
                }),
            }),
          }),
        });
        const threadId = ThreadId.make("grok-native-input");
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const selection = { instanceId, model: "default" };
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("grok-native-input"),
          modelSelection: selection,
          runtimePolicy: policy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy: policy,
            now: yield* DateTime.now,
            ordinal: 23,
            messageCreatedBy: createdBy,
            messageCreationSource: createdBy === "user" ? "web" : "mcp",
          }),
        );
        const events = yield* runtime.events.pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        );
        const turns = events.flatMap((event) =>
          event.type === "provider_turn.updated" ? [event.providerTurn] : [],
        );
        assert.equal(
          turns.at(-1)?.nativeTurnRef?.nativeId,
          promptIndex === undefined ? "mock-session-1:turn:23" : `prompt:${promptIndex}`,
        );
        assert.equal(
          turns.at(-1)?.nativeTurnRef?.strength,
          promptIndex === undefined ? "weak" : "strong",
        );
        assert.equal(turns.at(-1)?.id, turns[0]?.id); // Correlation cannot change the orchestration identity.
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect.each([
    { fallback: false, bare: false },
    { fallback: true, bare: false },
    { fallback: false, bare: true },
    { fallback: true, bare: true },
  ])(
    "Grok native instructions respect bare at open/fallback and rollback: %s",
    ({ fallback, bare }) =>
      Effect.gen(function* () {
        const requests: Array<AcpSessionRuntime.AcpSessionRequestLogEvent> = [];
        const native = makeMockRuntime({
          childProcessSpawner: yield* ChildProcessSpawner.ChildProcessSpawner,
          mockAgentPath: yield* (yield* Path.Path).fromFileUrl(
            new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
          ),
          environment: fallback ? { T3_ACP_FAIL_LOAD_SESSION: "1" } : {},
        });
        const instanceId = ProviderInstanceId.make("grok-pointer-test");
        const threadId = ThreadId.make("thread-grok-pointer-test");
        const adapter = yield* makeAcpAdapter({
          instanceId,
          selfInvocation: yield* resolveSelfInvocation(),
          flavor: {
            driver: ProviderDriverKind.make("grok"),
            capabilities: AcpProviderCapabilities,
            makeRuntime: (input) =>
              native({
                ...input,
                requestLogger: (event) =>
                  Effect.sync(() => {
                    requests.push(event);
                  }),
              }),
          },
        });
        const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
          ...(bare ? { bare: { additions: [] } } : {}),
        });
        const selection = { instanceId, model: "default" };
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("session-grok-pointer-test"),
          modelSelection: selection,
          runtimePolicy: policy,
          newSessionInstructions: "installed A",
          ...(fallback ? { initialNativeThreadId: "missing-session" } : {}),
        });
        const receipts = runtime.createdSessions!();
        if (bare) assert.deepEqual(receipts, []);
        else {
          assert.lengthOf(receipts, 1);
          assert.strictEqual(receipts[0]!.text, "installed A");
          assert.strictEqual(receipts[0]!.site, fallback ? "fallback" : "open");
        }
        const thread = yield* runtime.ensureThread({
          threadId,
          modelSelection: selection,
          runtimePolicy: policy,
        });
        assert.isString(thread.nativeThreadRef?.nativeId);
        if (!bare)
          assert.strictEqual(thread.nativeThreadRef?.nativeId, receipts[0]!.nativeSessionId);
        const rewound = yield* runtime.rollbackThread({
          providerThread: thread,
          target: {
            type: "thread_start",
            appRunOrdinal: 0,
            checkpointId: CheckpointId.make("instructions-rollback"),
          },
          providerThreadTurns: [],
          newSessionInstructions: "installed B",
        });
        // The rewind leaves the new session, with its rules, to the next load.
        assert.isNull(rewound.providerThread.nativeThreadRef);
        const replacement = yield* runtime.ensureThread({
          threadId,
          modelSelection: selection,
          runtimePolicy: policy,
          existingProviderThread: rewound.providerThread,
        });
        const all = runtime.createdSessions!();
        if (bare) assert.deepEqual(all, []);
        else {
          assert.lengthOf(all, 2);
          assert.strictEqual(all[1]!.site, "rollback");
          assert.strictEqual(all[1]!.text, "installed B");
          assert.strictEqual(all[1]!.nativeSessionId, replacement.nativeThreadRef?.nativeId);
        }
        const calls = requests.filter((event) => event.status === "started");
        const created = calls.filter((event) => event.method === "session/new");
        assert.lengthOf(created, 2);
        if (bare) {
          for (const event of calls)
            assert.notNestedProperty((event.payload ?? {}) as object, "_meta.rules");
          assert.notInclude(JSON.stringify(calls), "installed A");
          assert.notInclude(JSON.stringify(calls), "installed B");
        } else {
          assert.deepStrictEqual(
            created.map((event) => (event.payload as { _meta: { rules: string } })._meta.rules),
            ["installed A", "installed B"],
          );
        }
        assert.isFalse(calls.some((event) => event.method === "session/prompt"));
        for (const event of calls.filter(
          (event) => event.method === "initialize" || event.method === "session/load",
        ))
          assert.notNestedProperty((event.payload ?? {}) as object, "_meta.rules");
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.live("settles a Grok background command that completed before an ACP v2 idle error", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const mockAgentPath = yield* bundledMockAgentPath;
      const instanceId = ProviderInstanceId.make("grok-idle-error-background");
      const adapter = yield* makeGrokAdapterV2({
        instanceId,
        settings: DEFAULT_GROK_SETTINGS,
        environment: {},
        hostPlatform: yield* HostProcess.Platform,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeMockRuntime({
            childProcessSpawner,
            mockAgentPath,
            environment: { T3_ACP_IDLE_ERROR: "grok-background" },
          })(input).pipe(Effect.flatMap(makeXAiPromptCompletionRuntime)),
      });
      const threadId = ThreadId.make("grok-idle-error-background");
      const modelSelection = { instanceId, model: "default" } as const;
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("grok-idle-error-background"),
        modelSelection,
        runtimePolicy,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      yield* runtime.startTurn(
        makeTurnInput({
          threadId,
          providerThread,
          instanceId,
          runtimePolicy,
          now: yield* DateTime.now,
        }),
      );
      const events = yield* runtime.events.pipe(
        Stream.takeUntil((event) => event.type === "turn.terminal"),
        Stream.runCollect,
      );
      const terminal = events.at(-1);
      assert.equal(terminal?.type === "turn.terminal" ? terminal.status : undefined, "failed");
      const command = events.findLast(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === "call-idle-error-background",
      );
      assert.equal(
        command?.type === "turn_item.updated" ? command.turnItem.status : undefined,
        "completed",
      );
    }).pipe(Effect.provide(layerTest)),
  );

  // Oracle: Grok incident frames. Command completion must release the turn even
  // when the CLI keeps the prompt RPC and process alive. Command polls stay visible.
  it.live(
    "completes a structured Grok background command from poll with an unanswered prompt RPC",
    () =>
      Effect.gen(function* () {
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const mockAgentPath = yield* bundledMockAgentPath;
        const instanceId = ProviderInstanceId.make("grok-background-completion");
        const adapter = yield* makeGrokAdapterV2({
          instanceId,
          settings: DEFAULT_GROK_SETTINGS,
          environment: {},
          hostPlatform: yield* HostProcess.Platform,
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: (input) =>
            makeMockRuntime({
              childProcessSpawner,
              mockAgentPath,
              environment: { T3_ACP_GROK_BACKGROUND_TASK_COMPLETION: "poll" },
            })(input).pipe(Effect.flatMap(makeXAiPromptCompletionRuntime)),
        });
        const threadId = ThreadId.make("grok-background-completion");
        const modelSelection = { instanceId, model: "default" } as const;
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("grok-background-completion"),
          modelSelection,
          runtimePolicy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped,
        );
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy,
            now: yield* DateTime.now,
          }),
        );
        const observed = yield* Stream.fromQueue(events).pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        );
        const allEvents = [...observed];
        let next = yield* Queue.poll(events);
        while (Option.isSome(next)) {
          allEvents.push(next.value);
          next = yield* Queue.poll(events);
        }
        const terminals = allEvents.filter((event) => event.type === "turn.terminal");
        assert.deepEqual(
          terminals.map((event) => event.status),
          ["completed"],
        );
        const items = allEvents.flatMap((event) =>
          event.type === "turn_item.updated" ? [event.turnItem] : [],
        );
        assert.isFalse(items.some((item) => item.type === "subagent"));
        const command = items.findLast(
          (item) => item.nativeItemRef?.nativeId === "call-fb9d0000-0000-0000-0000-000000000026-29",
        );
        assert.equal(command?.type, "command_execution");
        assert.equal(command?.status, "completed");
        assert.isTrue(
          items.some((item) => item.nativeItemRef?.nativeId === "call-background-poll"),
          "command TaskOutput must retain its normal tool frame",
        );
      }).pipe(Effect.provide(layerTest)),
  );

  it.live("hands the flavor the selection a live session was last configured with", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const path = yield* Path.Path;
      const selfInvocation = yield* resolveSelfInvocation();
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      const instanceId = ProviderInstanceId.make("acp-test-previous-selection");
      const previousSelections: Array<ModelSelection | null> = [];
      const adapter = yield* makeAcpAdapter({
        instanceId,
        flavor: {
          driver: ACP_TEST_DRIVER,
          capabilities: AcpProviderCapabilities,
          makeRuntime: makeMockRuntime({ childProcessSpawner, mockAgentPath }),
          applyModelSelection: ({ modelSelection, previousSelection }) =>
            Effect.sync(() => {
              previousSelections.push(previousSelection);
              return modelSelection.model;
            }),
        },
        selfInvocation,
      });
      const threadId = ThreadId.make("thread-acp-previous-selection");
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const initial: ModelSelection = { instanceId, model: "default" };
      const alternate: ModelSelection = { instanceId, model: "composer-2" };
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-acp-previous-selection"),
        modelSelection: initial,
        runtimePolicy,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: initial,
        runtimePolicy,
      });
      // Activation describes the session itself, so the flavor starts from the
      // setup alone; later same-runtime switches reuse that stored setup and
      // get the selection they applied last.
      for (const modelSelection of [alternate, initial]) {
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy,
            now: yield* DateTime.now,
            modelSelection,
          }),
        );
        yield* runtime.events.pipe(
          Stream.filter((event) => event.type === "turn.terminal"),
          Stream.runHead,
        );
      }
      assert.deepEqual(previousSelections, [null, initial, alternate]);
    }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  // Grok expands only a leading `/name`, so a picked leading `$name`
  // must reach it in that form; anything else keeps the user's text.
  it.live.each([
    { text: "$deploy ship it", sent: "/deploy ship it", native: true },
    { text: "ship $deploy", sent: "ship $deploy", native: false },
    { text: "$other ship it", sent: "$other ship it", native: false },
  ])("Grok sends $text with a picked skill as $sent", ({ text, sent, native }) =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const fileSystem = yield* FileSystem.FileSystem;
      const mockAgentPath = yield* bundledMockAgentPath;
      const hostPlatform = yield* HostProcess.Platform;
      // Stands in for `grok inspect --json`, the catalog behind the `$` picker.
      const catalog = { skills: [{ name: "deploy", source: { path: "/s/deploy/SKILL.md" } }] };
      const grokPath = writeFakeCli({
        directory: yield* fileSystem.makeTempDirectoryScoped(),
        name: "grok",
        source: `process.stdout.write(${JSON.stringify(`${JSON.stringify(catalog)}\n`)});\n`,
        platform: hostPlatform,
      });
      const protocolEvents = yield* Queue.unbounded<EffectAcpProtocol.AcpProtocolLogEvent>();
      const instanceId = ProviderInstanceId.make("grok-skill-mention");
      const adapter = yield* makeGrokAdapterV2({
        instanceId,
        settings: { ...DEFAULT_GROK_SETTINGS, binaryPath: grokPath },
        // The fake CLI needs `node` on its PATH.
        environment: { ...process.env },
        hostPlatform,
        selfInvocation: yield* resolveSelfInvocation(),
        makeRuntime: (input) =>
          makeMockRuntime({ childProcessSpawner, mockAgentPath, protocolEvents })(input).pipe(
            Effect.flatMap(makeXAiPromptCompletionRuntime),
          ),
      });
      const threadId = ThreadId.make("grok-skill-mention");
      const modelSelection = { instanceId, model: "default" } as const;
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("grok-skill-mention"),
        modelSelection,
        runtimePolicy,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      yield* runtime.startTurn(
        makeTurnInput({
          threadId,
          providerThread,
          instanceId,
          runtimePolicy,
          now: yield* DateTime.now,
          messageText: text,
        }),
      );
      const prompt = yield* Stream.fromQueue(protocolEvents).pipe(
        Stream.filter(
          (event) =>
            event.direction === "outgoing" && rawProtocolMethod(event) === "session/prompt",
        ),
        Stream.runHead,
      );
      const blocks = rawProtocolPromptTextBlocks(Option.getOrThrow(prompt));
      if (native) {
        // Same shape as a typed native command: one bare text block, no T3 instructions.
        assert.deepEqual(blocks, [{ type: "text", text: sent }]);
      } else {
        assert.isTrue(blocks.some((block) => block.text.includes(sent)));
        assert.isFalse(blocks.some((block) => block.text.trimStart().startsWith("/")));
      }
    }).pipe(Effect.provide(layerTest)),
  );

  // Command completion must release the turn even when the CLI keeps the prompt RPC and process
  // alive. Kill calls stay visible.
  it.live.each([
    { shape: "output_only", expectedCommand: { type: "command_execution", status: "completed" } },
    { shape: "variant_only", expectedCommand: { type: "command_execution", status: "completed" } },
    { shape: "killed", expectedCommand: { type: "command_execution", status: "completed" } },
    {
      shape: "already_exited",
      expectedCommand: { type: "command_execution", status: "completed" },
    },
    {
      shape: "known_failure",
      expectedCommand: { type: "command_execution", status: "failed", output: "known failure\n" },
    },
  ] as const)(
    "completes a Grok KillTask command ($shape) and preserves any known result",
    ({ shape, expectedCommand }) =>
      Effect.gen(function* () {
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const mockAgentPath = yield* bundledMockAgentPath;
        const instanceId = ProviderInstanceId.make("grok-kill-completion");
        const adapter = yield* makeGrokAdapterV2({
          instanceId,
          settings: DEFAULT_GROK_SETTINGS,
          environment: {},
          hostPlatform: yield* HostProcess.Platform,
          selfInvocation: yield* resolveSelfInvocation(),
          makeRuntime: (input) =>
            makeMockRuntime({
              childProcessSpawner,
              mockAgentPath,
              environment: { T3_ACP_GROK_KILL_TASK_SHAPE: shape },
            })(input).pipe(Effect.flatMap(makeXAiPromptCompletionRuntime)),
        });
        const threadId = ThreadId.make("grok-kill-completion");
        const modelSelection = { instanceId, model: "default" } as const;
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("grok-kill-completion"),
          modelSelection,
          runtimePolicy,
        });
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped,
        );
        yield* runtime.startTurn(
          makeTurnInput({
            threadId,
            providerThread,
            instanceId,
            runtimePolicy,
            now: yield* DateTime.now,
          }),
        );
        const observed = yield* Stream.fromQueue(events).pipe(
          Stream.takeUntil((event) => event.type === "turn.terminal"),
          Stream.runCollect,
        );
        const allEvents = [...observed];
        let next = yield* Queue.poll(events);
        while (Option.isSome(next)) {
          allEvents.push(next.value);
          next = yield* Queue.poll(events);
        }
        const terminals = allEvents.filter((event) => event.type === "turn.terminal");
        assert.deepEqual(
          terminals.map((event) => event.status),
          ["completed"],
        );
        const items = allEvents.flatMap((event) =>
          event.type === "turn_item.updated" ? [event.turnItem] : [],
        );
        assert.isFalse(items.some((item) => item.type === "subagent"));
        const command = items.findLast(
          (item) => item.nativeItemRef?.nativeId === "kill-target-command",
        );
        assert.deepInclude(command, expectedCommand);
        assert.isTrue(
          items.some((item) => item.nativeItemRef?.nativeId === "kill-command"),
          "KillTask must retain its normal tool frame",
        );
      }).pipe(Effect.provide(layerTest)),
  );

  it.live("terminalizes an empty successful foreground Bash tool when the turn completes", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const selfInvocation = yield* resolveSelfInvocation();
      const mockAgentPath = yield* bundledMockAgentPath;
      const protocolEvents = yield* Queue.bounded<EffectAcpProtocol.AcpProtocolLogEvent>(256);
      const instanceId = ProviderInstanceId.make("acp-test");
      const adapter = yield* makeAcpAdapter({
        instanceId,
        flavor: {
          driver: ACP_TEST_DRIVER,
          capabilities: AcpProviderCapabilities,
          makeRuntime: makeMockRuntime({
            childProcessSpawner,
            mockAgentPath,
            environment: (runtimeOrdinal) =>
              runtimeOrdinal === 1 ? { T3_ACP_EMIT_EMPTY_SUCCESSFUL_BASH_THEN_HANG: "1" } : {},
            ownDetachedProcessGroup: true,
            processGroupTerminationGrace: 0,
            protocolEvents,
          }),
          normalizeToolCall: normalizeXAiAcpToolCallState,
          restartRuntimeAfterInterrupt: true,
          terminateRuntimeProcessGroupOnInterrupt: true,
        },
        selfInvocation,
      });
      const threadId = ThreadId.make("thread-acp-empty-successful-bash");
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const modelSelection = { instanceId, model: "default" } as const;
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-acp-empty-successful-bash"),
        modelSelection,
        runtimePolicy,
      });
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) => Queue.offer(events, event)),
        Effect.forkScoped,
      );
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      yield* runtime.startTurn(
        makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now }),
      );

      const statuses: string[] = [];
      let runningStartedAt: DateTime.Utc | null = null;
      let completedStartedAt: DateTime.Utc | null = null;
      let completedAt: DateTime.Utc | null = null;
      let completedInput: string | null = null;
      let completedOutput: string | null | undefined;
      let completedExitCode: number | null | undefined;
      let runningProjectedExitCode: number | undefined = undefined;
      let terminal = false;
      while (!terminal) {
        const event = yield* Queue.take(events);
        if (
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === "tool-call-empty-success-1"
        ) {
          statuses.push(event.turnItem.status);
          if (event.turnItem.status === "running") {
            runningStartedAt ??= event.turnItem.startedAt;
            if (event.turnItem.type === "command_execution") {
              runningProjectedExitCode = event.turnItem.exitCode;
            }
          }
          if (event.turnItem.status === "completed") {
            completedStartedAt = event.turnItem.startedAt;
            completedAt = event.turnItem.completedAt;
            if (event.turnItem.type === "command_execution") {
              completedInput = event.turnItem.input;
              completedOutput = event.turnItem.output;
              completedExitCode = event.turnItem.exitCode;
            }
          }
        }
        if (event.type === "turn.terminal") terminal = true;
      }

      assert.deepEqual(statuses, ["running", "running", "completed"]);
      assert.deepEqual(completedStartedAt, runningStartedAt);
      assert.isNotNull(completedAt);
      assert.equal(completedInput, "true");
      assert.equal(completedOutput, undefined);
      assert.equal(
        runningProjectedExitCode,
        undefined,
        "mid-stream exit_code must not project until the tool is terminal",
      );
      assert.equal(completedExitCode, 0);

      yield* Queue.takeAll(protocolEvents);
      yield* runtime
        .startTurn(
          makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 2 }),
        )
        .pipe(Effect.forkScoped);
      yield* Stream.fromQueue(protocolEvents).pipe(
        Stream.filter(
          (event) =>
            event.direction === "outgoing" && rawProtocolMethod(event) === "session/prompt",
        ),
        Stream.runHead,
      );
      const secondProviderTurnId = idAllocator.derive.providerTurn({
        driver: ACP_TEST_DRIVER,
        nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:2"),
      });
      yield* runtime.interruptTurn({
        providerThread,
        providerTurnId: secondProviderTurnId,
        requestRuntimeRestart: true,
      });
      yield* runtime.startTurn(
        makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 3 }),
      );
      const loadAfterRestart = yield* Stream.fromQueue(protocolEvents).pipe(
        Stream.filter(
          (event) =>
            event.direction === "outgoing" && rawProtocolMethod(event) === "session/resume",
        ),
        Stream.runHead,
      );
      assert.isTrue(Option.isSome(loadAfterRestart));
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("session/load replay does not leave post-settle background work pending", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const selfInvocation = yield* resolveSelfInvocation();
      const mockAgentPath = yield* bundledMockAgentPath;
      const instanceId = ProviderInstanceId.make("acp-test");
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
      const adapter = yield* makeAcpAdapter({
        instanceId,
        selfInvocation,
        flavor: {
          driver: ACP_TEST_DRIVER,
          capabilities: AcpProviderCapabilities,
          enablePostSettleContinuation: true,
          normalizeToolCall: normalizeXAiAcpToolCallState,
          makeRuntime: makeMockRuntime({
            childProcessSpawner,
            mockAgentPath,
            wrapRuntime: (runtime) => ({
              ...runtime,
              handleSessionUpdate: (handler) =>
                Effect.sync(() => {
                  sessionUpdateHandler = handler;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
            }),
          }),
        },
        continuationRequests: { offer: () => Effect.void },
      });
      const threadId = ThreadId.make("thread-acp-load-replay-background");
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const modelSelection = { instanceId, model: "default" } as const;
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("provider-session-acp-load-replay-background"),
        modelSelection,
        runtimePolicy,
      });
      if (runtime.hasPendingBackgroundWork === undefined) {
        return yield* Effect.die("ACP runtime must expose hasPendingBackgroundWork.");
      }
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      assert.isFalse(yield* runtime.hasPendingBackgroundWork);
      assert.isDefined(sessionUpdateHandler, "session update handler must be wired");

      // A large session/load replays its tail after the session is active.
      yield* sessionUpdateHandler!({
        sessionId: "mock-session-1",
        _meta: { isReplay: true },
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "old reply from history" },
        },
      });
      yield* sessionUpdateHandler!({
        sessionId: "mock-session-1",
        _meta: { isReplay: true },
        update: {
          sessionUpdate: "tool_call",
          toolCallId: "replayed-tool-1",
          title: "run_command",
          kind: "execute",
          status: "completed",
          rawInput: { command: "echo old" },
        },
      });
      yield* Effect.yieldNow;

      assert.isFalse(
        yield* runtime.hasPendingBackgroundWork,
        "replayed history must not pin background work",
      );
      const snapshot = yield* runtime.readThreadSnapshot({ providerThread });
      assert.deepEqual(
        snapshot.messages.map((message) => message.text),
        ["old reply from history"],
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("projects completed-root carryover eagerly and drain cannot resurrect it", () =>
    Effect.gen(function* () {
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const selfInvocation = yield* resolveSelfInvocation();
      const mockAgentPath = yield* bundledMockAgentPath;
      const protocolEvents = yield* Queue.bounded<EffectAcpProtocol.AcpProtocolLogEvent>(256);
      const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
        [];
      const instanceId = ProviderInstanceId.make("acp-test");
      const childSessionId = "019f44a6-4820-7402-925d-bc862ee711dd";
      let subagentPhase: "spawn" | "complete" = "spawn";
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
      const adapter = yield* makeAcpAdapter({
        instanceId,
        flavor: {
          driver: ACP_TEST_DRIVER,
          capabilities: AcpProviderCapabilities,
          enablePostSettleContinuation: true,
          normalizeToolCall: normalizeXAiAcpToolCallState,
          extractSubagentUpdate: (toolCall) =>
            extractXAiAcpSubagentUpdate(toolCall) ??
            (toolCall.toolCallId !== "tool-call-generic-1"
              ? undefined
              : subagentPhase === "spawn"
                ? {
                    nativeTaskId: "task-generic-1",
                    prompt: "background subagent",
                    title: "background subagent",
                    model: null,
                    status: "running",
                    childSessionId,
                    result: null,
                  }
                : {
                    nativeTaskId: "task-generic-1",
                    prompt: "",
                    title: null,
                    model: null,
                    status: "completed",
                    childSessionId,
                    result: "SUB_DONE",
                  }),
          makeRuntime: makeMockRuntime({
            childProcessSpawner,
            mockAgentPath,
            environment: { T3_ACP_EMIT_GENERIC_TOOL_PLACEHOLDERS: "1" },
            protocolEvents,
            wrapRuntime: (runtime) => ({
              ...runtime,
              handleSessionUpdate: (handler) =>
                Effect.sync(() => {
                  sessionUpdateHandler = handler;
                }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
            }),
          }),
        },
        selfInvocation,
        continuationRequests: {
          offer: (request) =>
            Effect.sync(() => {
              continuationRequests.push(request);
            }),
        },
      });
      const threadId = ThreadId.make("thread-acp-completed-root-eager-carryover");
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const modelSelection = { instanceId, model: "default" } as const;
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make(
          "provider-session-acp-completed-root-eager-carryover",
        ),
        modelSelection,
        runtimePolicy,
      });
      if (runtime.hasPendingBackgroundWork === undefined) {
        return yield* Effect.die(
          "ACP runtime must expose hasPendingBackgroundWork when post-settle continuation is enabled.",
        );
      }
      const hasPendingBackgroundWork = runtime.hasPendingBackgroundWork;
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) => Queue.offer(events, event)),
        Effect.forkScoped,
      );
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      yield* runtime.startTurn(
        makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now }),
      );
      yield* Stream.fromQueue(protocolEvents).pipe(
        Stream.filter(
          (event) =>
            event.direction === "incoming" &&
            event.stage === "raw" &&
            typeof event.payload === "string" &&
            event.payload.includes('"stopReason"'),
        ),
        Stream.runHead,
      );
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      yield* TestClock.adjust("1 second");

      const firstProviderTurnId = idAllocator.derive.providerTurn({
        driver: ACP_TEST_DRIVER,
        nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:1"),
      });
      let firstTerminalStatus: string | null = null;
      while (firstTerminalStatus === null) {
        const event = yield* Queue.take(events);
        if (event.type === "turn.terminal" && event.providerTurnId === firstProviderTurnId) {
          firstTerminalStatus = event.status;
        }
      }
      assert.equal(firstTerminalStatus, "completed");
      assert.isTrue(yield* hasPendingBackgroundWork);
      assert.isDefined(sessionUpdateHandler, "session update handler must be wired");

      // Grok reports spawn ACKs as completed tools with running subagents and non-empty prompts.
      yield* sessionUpdateHandler!({
        sessionId: "mock-session-1",
        update: {
          sessionUpdate: "tool_call",
          toolCallId: "tool-call-generic-1",
          title: "spawn_subagent",
          kind: "other",
          status: "completed",
          rawInput: {
            description: "background subagent",
            prompt: "background subagent",
            subagent_type: "general-purpose",
          },
          rawOutput: {
            type: "Text",
            text: [
              "Subagent started in background.",
              `subagent_id: ${childSessionId}`,
              "type: general-purpose",
              "description: background subagent",
              "",
              `Use get_command_or_subagent_output with task_ids=["${childSessionId}"] and timeout_ms to wait for results.`,
            ].join("\n"),
          },
        },
      });

      subagentPhase = "complete";
      yield* sessionUpdateHandler!({
        sessionId: childSessionId,
        update: {
          sessionUpdate: "tool_call_update" as const,
          toolCallId: "tool-call-generic-1",
          title: "background subagent",
          kind: "other" as const,
          status: "completed" as const,
          rawOutput: { content: "SUB_DONE" },
        },
      });
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;

      let eagerCompletedUpdates = 0;
      let eagerRunningUpdates = 0;
      let polled = yield* Queue.poll(events);
      while (Option.isSome(polled)) {
        const event = polled.value;
        if (event.type === "turn_item.updated" && event.turnItem.type === "subagent") {
          if (event.turnItem.status === "completed") eagerCompletedUpdates += 1;
          if (event.turnItem.status === "running") eagerRunningUpdates += 1;
        }
        polled = yield* Queue.poll(events);
      }
      assert.equal(eagerCompletedUpdates, 1, "completed root must project before any attach");
      assert.equal(eagerRunningUpdates, 0);
      assert.lengthOf(continuationRequests, 1);
      assert.isTrue(yield* hasPendingBackgroundWork, "buffered spawn ACK still requires a drain");

      const continuationNow = yield* DateTime.now;
      const continuationInput = makeTurnInput({
        threadId,
        providerThread,
        instanceId,
        runtimePolicy,
        now: continuationNow,
        ordinal: 2,
        messageCreatedBy: "agent",
        messageCreationSource: "provider",
        messageText: "Background task completed.",
      });
      yield* runtime.startTurn(continuationInput);
      yield* Effect.yieldNow;
      let replayedLineages = 0;
      let replayedSubagentUpdates = 0;
      let replayedTurnItems = 0;
      polled = yield* Queue.poll(events);
      while (Option.isSome(polled)) {
        const event = polled.value;
        if (event.type === "app_thread.created") {
          replayedLineages += 1;
        }
        if (event.type === "subagent.updated" && event.subagent.runId === continuationInput.runId) {
          replayedSubagentUpdates += 1;
        }
        if (
          event.type === "turn_item.updated" &&
          event.turnItem.runId === continuationInput.runId
        ) {
          replayedTurnItems += 1;
        }
        polled = yield* Queue.poll(events);
      }
      assert.equal(replayedLineages, 0, "buffered spawn ACK must not create a second lineage");
      assert.equal(
        replayedSubagentUpdates,
        0,
        "buffered spawn ACK must not re-open the terminal subagent",
      );
      assert.equal(
        replayedTurnItems,
        0,
        "buffered spawn ACK must not create a continuation-owned turn item",
      );
      assert.isFalse(yield* hasPendingBackgroundWork);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    "background server",
    "command quoting spawn subagents",
    "background server killed by a follow-up",
    "background server polled by a follow-up",
    "background server polled after end",
    "background server polled after partial end",
    "background server polled running after end",
    "background server frame after end",
    "background build wake beside running server",
    "background build wake after server end",
    "Stop after background end",
    "Stop after foreground completion",
    "runtime replacement",
    "failed runtime replacement",
    "persistent monitor terminal wake",
    "legacy persistent monitor wake",
    "bounded background retention",
    "session release",
    "background server with output before root completion",
    "legacy persistent monitor wake with output before root completion",
    "persistent monitor terminal wake with output before root completion",
    "background server polled after end under cache pressure",
    "nonpersistent monitor polled after end under cache pressure",
    "background server frame after end under cache pressure",
    "background server polled running after end under cache pressure",
  ] as const)("Grok settles its reply with a %s (#435)", (caseName) =>
    Effect.gen(function* () {
      const beforeRootTick = caseName.endsWith(" with output before root completion");
      const cachePressure = caseName.endsWith(" under cache pressure");
      const nonpersistentMonitor = caseName.startsWith("nonpersistent monitor");
      const scenario = caseName
        .replace("nonpersistent monitor", "background server")
        .replace(" with output before root completion", "")
        .replace(" under cache pressure", "");
      const isPolling = scenario.startsWith("background server polled");
      const isBuildWake = scenario.startsWith("background build wake");
      const isContinuation = isBuildWake || scenario === "persistent monitor terminal wake";
      const endedBeforeResult =
        scenario === "background server polled after end" ||
        scenario === "background server polled after partial end" ||
        scenario === "background server polled running after end" ||
        scenario === "background server frame after end" ||
        scenario === "Stop after background end";
      const buildTaskId = "01a14f36-1b68-7092-a0bd-62d0a91cb320";
      const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const path = yield* Path.Path;
      const selfInvocation = yield* resolveSelfInvocation();
      const mockAgentPath = yield* path.fromFileUrl(
        new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
      );
      type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
      let send: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
      const promptCalled = yield* Deferred.make<void>();
      const secondPromptCalled = yield* Deferred.make<void>();
      const thirdPromptCalled = yield* Deferred.make<void>();
      let retainedTools: ReadonlyArray<{ readonly toolCallId: string }> = [];
      const promptGate = yield* Deferred.make<EffectAcpSchema.PromptResponse>();
      const held = yield* Deferred.make<void>();
      const finalizeScheduled = yield* Deferred.make<Duration.Input>();
      const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
        [];
      let promptCount = 0;
      const extensionHandlers = new Map<
        string,
        (params: unknown) => Effect.Effect<void, EffectAcpErrors.AcpError>
      >();
      const instanceId = ProviderInstanceId.make("grok");
      const makeRuntime = makeMockRuntime({
        childProcessSpawner,
        mockAgentPath,
        environment: { T3_ACP_HANG_PROMPT_FOREVER: "1" },
        wrapRuntime: (runtime, runtimeOrdinal) => ({
          ...runtime,
          start: () =>
            scenario === "failed runtime replacement" && runtimeOrdinal > 1
              ? Effect.fail(
                  new EffectAcpErrors.AcpTransportError({
                    detail: "Forced replacement startup failure",
                    cause: "test",
                  }),
                )
              : runtime.start().pipe(
                  Effect.map((started) => ({
                    ...started,
                    sessionId:
                      scenario === "Stop after background end"
                        ? "mock-session-1"
                        : `mock-session-${runtimeOrdinal}`,
                  })),
                ),
          // These cases prove adapter ownership, not native process teardown.
          terminateProcessGroup: Effect.void,
          handleSessionUpdate: (handler) =>
            Effect.sync(() => {
              send = handler;
            }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
          handleExtNotification: (method, schema, handler) =>
            Effect.sync(() => {
              extensionHandlers.set(method, (params) =>
                Schema.decodeUnknownEffect(schema)(params).pipe(
                  Effect.orDie,
                  Effect.flatMap(handler),
                ),
              );
            }),
          prompt: () =>
            Effect.gen(function* () {
              promptCount += 1;
              if (promptCount === 3) yield* Deferred.succeed(thirdPromptCalled, undefined);
              yield* Deferred.succeed(
                promptCount === 1 ? promptCalled : secondPromptCalled,
                undefined,
              );
              return yield* Deferred.await(promptGate);
            }),
        }),
      });
      const flavor = makeGrokAcpAdapterFlavor(
        {
          instanceId,
          settings: yield* decodeGrokSettings({}),
          environment: {},
          hostPlatform: "linux",
          selfInvocation,
          makeRuntime: (input) =>
            makeRuntime(input).pipe(Effect.flatMap(makeXAiPromptCompletionRuntime)),
        },
        "/home/test",
      );
      const adapter = yield* makeAcpAdapter({
        instanceId,
        flavor,
        selfInvocation,
        continuationRequests: {
          offer: (request) =>
            Effect.sync(() => {
              continuationRequests.push(request);
            }),
        },
        testHooks: {
          onBackgroundToolRetention: (tools) =>
            Effect.sync(() => {
              retainedTools = tools;
            }),
          afterPromptSettledWithBackgroundWork: () =>
            Deferred.succeed(held, undefined).pipe(Effect.asVoid),
          onDeferredFinalizeScheduled: (debounce) =>
            Deferred.succeed(finalizeScheduled, debounce).pipe(Effect.asVoid),
        },
      });
      const threadId = ThreadId.make(`grok-settlement-${scenario}`);
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: process.cwd(),
      });
      const modelSelection = { instanceId, model: "default" } as const;
      const releaseScope = scenario === "session release" ? yield* Scope.make() : undefined;
      if (releaseScope !== undefined)
        yield* Effect.addFinalizer(() => Scope.close(releaseScope, Exit.void));
      const runtime = yield* adapter
        .openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(`provider-session-${scenario}`),
          modelSelection,
          runtimePolicy,
        })
        .pipe(Effect.provideService(Scope.Scope, releaseScope ?? (yield* Scope.Scope)));
      const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
      yield* runtime.events.pipe(
        Stream.runForEach((event) => Queue.offer(events, event)),
        Effect.forkScoped,
      );
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
      });
      const now = yield* DateTime.now;
      yield* runtime.startTurn(
        makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now }),
      );
      yield* Deferred.await(promptCalled);
      const notify = extensionHandlers.get("_x.ai/session_notification");
      if (send === undefined || notify === undefined)
        return yield* Effect.die("missing update handlers");
      const sessionId = "mock-session-1";
      const taskId = "01a14f36-1b68-7092-a0bd-62d0a91cb319";
      const command =
        scenario === "command quoting spawn subagents"
          ? "printf '%s\\n' 'Do not spawn subagents.'"
          : "node server.js";
      if (scenario === "Stop after foreground completion") {
        // The native foreground terminal is omitted; root settlement closes it.
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "foreground-1",
            kind: "read",
            title: "Read a file",
            status: "in_progress",
            rawInput: { variant: "Read", file_path: "/tmp/unused" },
          },
        });
      }
      if (scenario === "legacy persistent monitor wake") {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "command-1",
            title: "Tool",
            kind: "other",
            status: "in_progress",
            rawInput: { command, persistent: true, description: "Watch ticks" },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "completed",
            content: [
              {
                type: "content",
                content: { type: "text", text: `Monitor started (task ${taskId})` },
              },
            ],
          },
        });
      } else {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "command-1",
            title: `Execute \`${command}\``,
            kind: "execute",
            status: "in_progress",
            rawInput:
              scenario === "persistent monitor terminal wake" || nonpersistentMonitor
                ? {
                    variant: "Monitor",
                    command,
                    persistent: !nonpersistentMonitor,
                    description: scenario,
                  }
                : { variant: "Bash", command, description: scenario },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            title: `[bg] ${command} (${taskId})`,
            status: "completed",
            rawOutput:
              scenario === "persistent monitor terminal wake" || nonpersistentMonitor
                ? {
                    type: "Monitor",
                    taskId,
                    persistent: !nonpersistentMonitor,
                    timeoutMs: 36000000,
                  }
                : {
                    type: "BackgroundTaskStarted",
                    task_id: taskId,
                    task_type: "bash",
                    status: "running",
                    command,
                  },
          },
        });
      }
      if (beforeRootTick) {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "in_progress",
            content: [{ type: "content", content: { type: "text", text: "in-turn output\n" } }],
            rawOutput: {
              type: "Bash",
              output_for_prompt: "in-turn output\n",
              exit_code: 0,
              command,
            },
          },
        });
      }
      if (isBuildWake) {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "build-1",
            kind: "execute",
            title: "Execute build",
            status: "in_progress",
            rawInput: { variant: "Bash", command: "npm run build" },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "build-1",
            status: "completed",
            rawOutput: {
              type: "BackgroundTaskStarted",
              task_id: buildTaskId,
              task_type: "bash",
              status: "running",
              command: "npm run build",
            },
          },
        });
      }
      if (scenario === "command quoting spawn subagents") {
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_completed",
            task_snapshot: {
              task_id: taskId,
              kind: "bash",
              exit_code: 0,
              output: "Do not spawn subagents.\n",
            },
          },
        });
      }
      yield* send({
        sessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "Finished." },
        },
      });
      if (nonpersistentMonitor) {
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_completed",
            task_snapshot: { task_id: taskId, kind: "monitor", exit_code: 0 },
          },
        });
      }
      // Grok reported this turn complete while session/prompt stayed open.
      yield* notify({
        sessionId,
        update: {
          sessionUpdate: "turn_completed",
          prompt_id: "t3-xai-prompt-1",
          stop_reason: "end_turn",
        },
      });
      const observed: Array<ProviderAdapter.ProviderAdapterEvent> = [];
      const terminal = Effect.gen(function* () {
        while (true) {
          const event = yield* Queue.take(events);
          observed.push(event);
          if (event.type === "turn.terminal") return event.status;
        }
      });
      const outcome = yield* Effect.raceFirst(
        terminal,
        Deferred.await(held).pipe(Effect.as("held")),
      );
      assert.equal(outcome, "completed", "a finished reply must release the run");
      assert.isFalse(observed.some((event) => event.type === "subagent.updated"));
      const commands = observed.flatMap((event) =>
        event.type === "turn_item.updated" && event.turnItem.type === "command_execution"
          ? [event.turnItem]
          : [],
      );
      if (scenario !== "legacy persistent monitor wake")
        assert.equal(
          commands.at(-1)?.status,
          scenario === "command quoting spawn subagents" || nonpersistentMonitor
            ? "completed"
            : "running",
        );
      const originalTerminal = observed.find((event) => event.type === "turn.terminal");
      if (originalTerminal === undefined) return yield* Effect.die("missing original terminal");
      if (releaseScope !== undefined) {
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        assert.isTrue(yield* runtime.hasPendingBackgroundWork);
        yield* Scope.close(releaseScope, Exit.void);
        assert.isFalse(
          yield* runtime.hasPendingBackgroundWork,
          "released sessions retain no live background state",
        );
        assert.lengthOf(retainedTools, 0, "session release clears background payloads");
        return;
      }

      if (beforeRootTick) {
        assert.equal(
          commands.at(-1)?.status,
          "running",
          "root completion must not end a registered background task after its ACK is replaced",
        );
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        assert.isTrue(
          yield* runtime.hasPendingBackgroundWork,
          "the live task must still pin its native session after root completion",
        );
      }

      if (scenario === "legacy persistent monitor wake") {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "in_progress",
            content: [{ type: "content", content: { type: "text", text: "tick 1\n" } }],
            rawOutput: { type: "Bash", output_for_prompt: "tick 1\n", exit_code: 0, command },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: "Tick 1 seen." },
            _meta: { promptId: `monitor-event-${taskId}` },
          },
        });
        assert.lengthOf(
          continuationRequests,
          0,
          "legacy monitor progress chatter must not wake a run",
        );
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        assert.isTrue(yield* runtime.hasPendingBackgroundWork, "the monitor remains live");
        return;
      }

      if (isBuildWake) {
        if (scenario === "background build wake after server end") {
          yield* notify({
            sessionId,
            update: {
              sessionUpdate: "task_completed",
              task_snapshot: {
                task_id: taskId,
                kind: "bash",
                exit_code: 0,
                output: "server stopped",
              },
            },
          });
        }
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_completed",
            task_snapshot: {
              task_id: buildTaskId,
              kind: "bash",
              exit_code: 0,
              output: "built",
            },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: "The build finished." },
            _meta: { promptId: `task-completed-${buildTaskId}` },
          },
        });
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "turn_completed",
            prompt_id: `task-completed-${buildTaskId}`,
            stop_reason: "end_turn",
          },
        });
        assert.lengthOf(
          continuationRequests,
          1,
          "a running server must not swallow another task's wake reply",
        );
      }
      if (scenario === "persistent monitor terminal wake") {
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "in_progress",
            rawOutput: { type: "Bash", output_for_prompt: "still watching", exit_code: 0 },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: "Still watching." },
            _meta: { promptId: `monitor-event-${taskId}` },
          },
        });
        assert.lengthOf(continuationRequests, 0, "streaming progress must not wake a run");
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "completed",
            rawOutput: { type: "Bash", output_for_prompt: "monitor stopped", exit_code: 0 },
          },
        });
        assert.lengthOf(continuationRequests, 1, "the terminal tool frame alone must wake a run");
        while (true) {
          const event = yield* Queue.take(events);
          observed.push(event);
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.type === "command_execution" &&
            event.turnItem.status === "completed"
          ) {
            assert.equal(event.turnItem.runId, commands[0]?.runId);
            assert.equal(event.turnItem.output, "monitor stopped");
            break;
          }
        }
      }
      if (scenario === "Stop after foreground completion") {
        yield* runtime.interruptTurn({
          providerThread,
          providerTurnId: originalTerminal.providerTurnId,
          requestRuntimeRestart: true,
        });
        while (true) {
          const event = yield* Queue.take(events);
          observed.push(event);
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "command-1" &&
            event.turnItem.status === "interrupted"
          )
            break;
        }
        const foregroundStatuses = observed.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === "foreground-1"
            ? [event.turnItem.status]
            : [],
        );
        assert.deepEqual(foregroundStatuses, ["running", "completed"]);
        return;
      }
      let followUpThread = providerThread;
      let followUpSessionId = sessionId;
      const originalSend = send;
      const afterOriginal = observed.length;
      if (scenario === "runtime replacement" || scenario === "failed runtime replacement") {
        // Session rules are a process-start option, so the load after this rollback replaces the runtime.
        const replacement = yield* runtime
          .rollbackThread({
            providerThread,
            providerThreadTurns: [],
            newSessionInstructions: "Grok session rules",
            target: {
              type: "thread_start",
              checkpointId: CheckpointId.make("background-owner-rollback"),
              appRunOrdinal: 0,
            },
          })
          .pipe(
            Effect.flatMap((rewound) =>
              runtime.ensureThread({
                threadId,
                modelSelection,
                runtimePolicy,
                existingProviderThread: rewound.providerThread,
              }),
            ),
            Effect.exit,
          );
        if (scenario === "failed runtime replacement") {
          // The rewind already dropped the old session, so there is no turn left to follow up.
          assert.isTrue(Exit.isFailure(replacement));
          return;
        } else {
          if (Exit.isFailure(replacement)) return yield* Effect.failCause(replacement.cause);
          followUpThread = replacement.value;
          followUpSessionId = "mock-session-2";
          assert.equal(followUpThread.nativeThreadRef?.nativeId, followUpSessionId);
        }
      }
      yield* runtime.startTurn(
        makeTurnInput({
          threadId,
          providerThread: followUpThread,
          instanceId,
          runtimePolicy,
          now,
          ordinal: 2,
          ...(isContinuation
            ? {
                messageCreatedBy: "agent" as const,
                messageCreationSource: "provider" as const,
                messageText: "Background task completed.",
              }
            : {}),
        }),
      );
      if (isContinuation) {
        const debounce = yield* Deferred.await(finalizeScheduled);
        yield* TestClock.adjust(debounce);
        assert.equal(yield* terminal, "completed");
        assert.equal(promptCount, 1, "a provider continuation attaches without another prompt RPC");
        assert.lengthOf(continuationRequests, 1);
        assert.isFalse(
          observed.some(
            (event) => event.type === "message.updated" && event.message.text === "Still watching.",
          ),
          "monitor progress chatter must not be replayed",
        );
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        if (scenario === "background build wake beside running server") {
          assert.isTrue(
            yield* runtime.hasPendingBackgroundWork,
            "a live shell still pins its provider session",
          );
          yield* notify({
            sessionId,
            update: {
              sessionUpdate: "task_completed",
              task_snapshot: {
                task_id: taskId,
                kind: "bash",
                exit_code: 0,
                output: "server stopped",
              },
            },
          });
        }
        assert.isFalse(yield* runtime.hasPendingBackgroundWork);
        if (isBuildWake) {
          const replies = observed.flatMap((event) =>
            event.type === "message.updated" &&
            event.message.role === "assistant" &&
            event.message.text === "The build finished."
              ? [event.message]
              : [],
          );
          assert.equal(new Set(replies.map((reply) => reply.id)).size, 1);
          assert.notEqual(replies[0]?.runId, commands[0]?.runId);
        }
        assert.isFalse(
          observed
            .slice(afterOriginal)
            .some(
              (event) =>
                event.type === "turn_item.updated" &&
                event.turnItem.type === "command_execution" &&
                event.turnItem.runId !== commands[0]?.runId,
            ),
          "the already projected monitor must not be replayed into its continuation",
        );
        return;
      }
      yield* Deferred.await(secondPromptCalled);
      if (scenario === "runtime replacement") {
        // oxlint-disable-next-line effecttsgo/nested-effect-gen-yield -- scopes the loop's early return
        const secondTurn = yield* Effect.gen(function* () {
          while (true) {
            const event = yield* Queue.take(events);
            observed.push(event);
            if (event.type === "provider_turn.updated" && event.providerTurn.ordinal === 2)
              return event.providerTurn;
          }
        });
        const retiredCards = observed
          .slice(afterOriginal)
          .flatMap((event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "command-1" &&
            event.turnItem.status === "interrupted"
              ? [event.turnItem]
              : [],
          );
        assert.lengthOf(
          retiredCards,
          1,
          "committed replacement must end its retired live background card",
        );
        assert.equal(retiredCards[0]?.runId, commands[0]?.runId);
        const afterReplacement = observed.length;
        yield* runtime.interruptTurn({
          providerThread: followUpThread,
          providerTurnId: secondTurn.id,
          requestRuntimeRestart: true,
        });
        assert.equal(yield* terminal, "interrupted");
        assert.isFalse(
          observed
            .slice(afterReplacement)
            .some(
              (event) =>
                event.type === "turn_item.updated" && event.turnItem.runId === commands[0]?.runId,
            ),
          "Stop in the replacement must not write items from the retired run",
        );
        return;
      }
      if (endedBeforeResult) {
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_completed",
            task_snapshot: {
              task_id: taskId,
              kind: "bash",
              exit_code: 0,
              ...(scenario === "background server polled after partial end"
                ? { output: "partial snapshot" }
                : scenario === "background server polled running after end"
                  ? { output: "final snapshot" }
                  : {}),
            },
          },
        });
      }
      if (cachePressure) {
        for (let index = 0; index < 128; index += 1) {
          const otherTaskId = `01a14f39-1b68-7092-a0bd-${String(index).padStart(12, "0")}`;
          yield* originalSend({
            sessionId,
            update: {
              sessionUpdate: "tool_call",
              toolCallId: `pressure-${index}`,
              title: "Execute true",
              kind: "execute",
              status: "completed",
              rawInput: { variant: "Bash", command: "true" },
              rawOutput: {
                type: "BackgroundTaskStarted",
                task_id: otherTaskId,
                task_type: "bash",
                status: "running",
                command: "true",
              },
            },
          });
          yield* notify({
            sessionId,
            update: {
              sessionUpdate: "task_completed",
              task_snapshot: { task_id: otherTaskId, kind: "bash", exit_code: 0, output: "done" },
            },
          });
        }
      }
      if (scenario === "Stop after background end") {
        const stoppedTaskId = "01a14f39-1b68-7092-a0bd-62d0a91cb319";
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "active-server",
            kind: "execute",
            title: "Execute node server2.js",
            status: "in_progress",
            rawInput: { variant: "Bash", command: "node server2.js" },
          },
        });
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "active-server",
            status: "completed",
            rawOutput: {
              type: "BackgroundTaskStarted",
              task_id: stoppedTaskId,
              task_type: "bash",
              status: "running",
              command: "node server2.js",
            },
          },
        });
        // oxlint-disable-next-line effecttsgo/nested-effect-gen-yield -- scopes the loop's early return
        const secondTurn = yield* Effect.gen(function* () {
          while (true) {
            const event = yield* Queue.take(events);
            observed.push(event);
            if (event.type === "provider_turn.updated" && event.providerTurn.ordinal === 2)
              return event.providerTurn;
          }
        });
        yield* runtime.interruptTurn({
          providerThread,
          providerTurnId: secondTurn.id,
          requestRuntimeRestart: true,
        });
        assert.equal(yield* terminal, "interrupted");
        const oldCardStatuses = observed.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.id === commands[0]?.id
            ? [event.turnItem.status]
            : [],
        );
        assert.equal(oldCardStatuses.at(-1), "completed");
        assert.isFalse(
          oldCardStatuses.includes("interrupted"),
          "Stop must not interrupt a historical terminal card",
        );
        const stoppedCard = observed
          .flatMap((event) =>
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "active-server"
              ? [event.turnItem]
              : [],
          )
          .at(-1);
        assert.equal(stoppedCard?.status, "interrupted");
        const afterStop = observed.length;
        yield* runtime.startTurn(
          makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 3 }),
        );
        yield* Deferred.await(thirdPromptCalled);
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "read-stopped-server",
            title: "get_command_or_subagent_output",
            kind: "other",
            status: "in_progress",
            rawInput: { variant: "TaskOutput", task_ids: [stoppedTaskId] },
          },
        });
        yield* send({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "read-stopped-server",
            status: "completed",
            rawOutput: {
              type: "TaskOutput",
              Result: {
                task_id: stoppedTaskId,
                status: "completed",
                exit_code: 0,
                output: "server2 stopped",
              },
            },
          },
        });
        const newNotify = extensionHandlers.get("_x.ai/session_notification");
        if (newNotify === undefined) return yield* Effect.die("missing replacement callback");
        yield* newNotify({
          sessionId,
          update: {
            sessionUpdate: "turn_completed",
            prompt_id: "t3-xai-prompt-1",
            stop_reason: "end_turn",
          },
        });
        assert.equal(yield* terminal, "completed");
        assert.isFalse(
          observed
            .slice(afterStop)
            .some(
              (event) =>
                event.type === "turn_item.updated" && event.turnItem.id === stoppedCard?.id,
            ),
          "a replacement runtime must not write the stopped card",
        );
        return;
      }
      if (scenario === "bounded background retention") {
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "large-read",
            title: "Read unrelated file",
            kind: "read",
            status: "completed",
            rawInput: { path: "/tmp/unrelated" },
            rawOutput: { content: "x".repeat(1024 * 1024) },
          },
        });
        for (let index = 0; index < 256; index += 1) {
          const id = `01a14f39-1b68-7092-a0bd-${String(index).padStart(12, "0")}`;
          yield* originalSend({
            sessionId,
            update: {
              sessionUpdate: "tool_call",
              toolCallId: `short-${index}`,
              title: "Execute echo done",
              kind: "execute",
              status: "completed",
              rawInput: { variant: "Bash", command: "echo done" },
              rawOutput: {
                type: "BackgroundTaskStarted",
                task_id: id,
                task_type: "bash",
                status: "running",
                command: "echo done",
              },
            },
          });
          yield* notify({
            sessionId,
            update: {
              sessionUpdate: "task_completed",
              task_snapshot: { task_id: id, kind: "bash", exit_code: 0, output: "done" },
            },
          });
        }
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        assert.isTrue(
          yield* runtime.hasPendingBackgroundWork,
          "the original server stays live beyond terminal cache pressure",
        );
        assert.isFalse(
          retainedTools.some((tool) => tool.toolCallId === "large-read"),
          "routing must not retain unrelated foreground output",
        );
        assert.isAtMost(
          retainedTools.length,
          129,
          "only live tasks plus 128 terminal tool payloads survive",
        );
        assert.isTrue(
          retainedTools.some((tool) => tool.toolCallId === "command-1"),
          "cache eviction cannot discard a live server",
        );
      }
      if (scenario === "background server polled running after end") {
        // Exceed the unregistered-task tombstone window: registered identity
        // must still reject a late running notice without pinning idle release.
        for (let index = 0; index < 129; index += 1) {
          yield* notify({
            sessionId,
            update: {
              sessionUpdate: "task_completed",
              task_snapshot: {
                task_id: `01a14f36-1b68-7092-a0bd-${String(index).padStart(12, "0")}`,
                kind: "bash",
                exit_code: 0,
              },
            },
          });
        }
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_backgrounded",
            task_id: taskId,
            tool_call_id: "command-1",
          },
        });
        if (runtime.hasPendingBackgroundWork === undefined)
          return yield* Effect.die("missing background work state");
        assert.isFalse(
          yield* runtime.hasPendingBackgroundWork,
          "an ended task must not become live again",
        );
      }
      if (scenario === "background server frame after end") {
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "in_progress",
            rawOutput: { type: "Bash", output_for_prompt: "late progress", command, exit_code: 0 },
          },
        });
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "command-1",
            status: "completed",
            rawOutput: { type: "Bash", output_for_prompt: "server stopped", command, exit_code: 0 },
          },
        });
      }
      if (scenario === "background server killed by a follow-up" || isPolling) {
        const killing = scenario === "background server killed by a follow-up";
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "later-task-result",
            title: killing ? "kill_command_or_subagent" : "get_command_or_subagent_output",
            kind: "other",
            status: "in_progress",
            rawInput: killing
              ? { variant: "KillTask", task_id: taskId }
              : { variant: "TaskOutput", task_ids: [taskId] },
          },
        });
        yield* originalSend({
          sessionId,
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "later-task-result",
            status: "completed",
            rawOutput: killing
              ? { type: "KillTask", Result: { task_id: taskId, outcome: "killed" } }
              : {
                  type: "TaskOutput",
                  Result: {
                    task_id: taskId,
                    ...(scenario === "background server polled running after end"
                      ? { status: "running", output: "stale partial" }
                      : { status: "completed", exit_code: 0, output: "server stopped" }),
                  },
                },
          },
        });
      }
      yield* notify({
        sessionId,
        update: {
          sessionUpdate: "turn_completed",
          prompt_id: "t3-xai-prompt-2",
          stop_reason: "end_turn",
        },
      });
      const followUp = yield* terminal;
      assert.equal(
        followUp,
        "completed",
        "the follow-up must run without interrupting the first reply",
      );
      if (
        scenario === "background server killed by a follow-up" ||
        isPolling ||
        scenario === "background server frame after end"
      ) {
        const originalCommands = observed.flatMap((event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.type === "command_execution" &&
          event.turnItem.runId === commands[0]?.runId
            ? [event.turnItem]
            : [],
        );
        const allOriginalIdUpdates = observed.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.id === commands[0]?.id
            ? [event.turnItem]
            : [],
        );
        assert.isTrue(
          allOriginalIdUpdates.every((item) => item.runId === commands[0]?.runId),
          "late command frames must keep their original run owner",
        );
        const terminalIndex = originalCommands.findIndex((item) => item.status === "completed");
        assert.isTrue(terminalIndex >= 0);
        assert.isTrue(
          originalCommands.slice(terminalIndex).every((item) => item.status === "completed"),
          "straggler progress must not reopen an ended command",
        );
        assert.isFalse(
          originalCommands.slice(terminalIndex).some((item) => item.output === "late progress"),
          "straggler progress must not overwrite a terminal command's output",
        );
        assert.equal(originalCommands.at(-1)?.status, "completed");
        if (cachePressure)
          assert.equal(
            originalCommands.at(-1)?.input,
            command,
            "hydration after payload eviction keeps the original command presentation",
          );
        if (isPolling || scenario === "background server frame after end")
          assert.equal(
            originalCommands.at(-1)?.output,
            scenario === "background server polled running after end"
              ? "final snapshot"
              : "server stopped",
          );
        assert.isFalse(observed.some((event) => event.type === "subagent.updated"));
      } else if (scenario !== "command quoting spawn subagents") {
        yield* notify({
          sessionId,
          update: {
            sessionUpdate: "task_completed",
            task_snapshot: {
              task_id: taskId,
              kind: "bash",
              exit_code: 0,
              output: "server stopped\n",
            },
          },
        });
        // oxlint-disable-next-line effecttsgo/nested-effect-gen-yield -- scopes the loop's early return
        const endedCommand = yield* Effect.gen(function* () {
          while (true) {
            const event = yield* Queue.take(events);
            if (
              event.type === "turn_item.updated" &&
              event.turnItem.type === "command_execution" &&
              event.turnItem.status === "completed"
            )
              return event.turnItem;
          }
        });
        assert.equal(
          endedCommand.runId,
          commands[0]?.runId,
          "late command output belongs to the original run",
        );
        assert.equal(endedCommand.output, "server stopped\n");
      }
    }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect(
    "staggered pre-settle completion keeps midTurn marks until last background task ends post-finalize",
    () =>
      Effect.gen(function* () {
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const selfInvocation = yield* resolveSelfInvocation();
        const mockAgentPath = yield* bundledMockAgentPath;
        const protocolEvents = yield* Queue.bounded<EffectAcpProtocol.AcpProtocolLogEvent>(256);
        const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
          [];
        type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
        let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
        const promptGate = yield* Deferred.make<EffectAcpSchema.PromptResponse>();
        const capturedMutation: {
          current:
            | ((mutation: {
                readonly sessionId: string;
                readonly taskId: string;
                readonly status: "running" | "completed" | "failed";
              }) => Effect.Effect<void>)
            | null;
        } = { current: null };
        const instanceId = ProviderInstanceId.make("acp-test");
        const adapter = yield* makeAcpAdapter({
          instanceId,
          flavor: {
            driver: ACP_TEST_DRIVER,
            capabilities: AcpProviderCapabilities,
            enablePostSettleContinuation: true,
            extractBackgroundTaskId: (toolCall) => {
              if (toolCall.toolCallId === "tool-call-monitor-a") return "task-monitor-a";
              if (toolCall.toolCallId === "tool-call-monitor-b") return "task-monitor-b";
              return undefined;
            },
            extractBackgroundToolMutation: (text) => {
              if (text.includes('Monitor "task-monitor-a" ended')) {
                return [{ taskId: "task-monitor-a", status: "completed", appendOutput: "" }];
              }
              if (text.includes('Monitor "task-monitor-b" ended')) {
                return [{ taskId: "task-monitor-b", status: "completed", appendOutput: "" }];
              }
              return [];
            },
            registerExtensions: (context) =>
              Effect.sync(() => {
                capturedMutation.current = context.applyBackgroundTaskMutation;
              }),
            makeRuntime: makeMockRuntime({
              childProcessSpawner,
              mockAgentPath,
              environment: { T3_ACP_HANG_PROMPT_FOREVER: "1" },
              protocolEvents,
              wrapRuntime: (runtime) => ({
                ...runtime,
                handleSessionUpdate: (handler) =>
                  Effect.sync(() => {
                    sessionUpdateHandler = handler;
                  }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
                prompt: () => Deferred.await(promptGate),
              }),
            }),
          },
          selfInvocation,
          continuationRequests: {
            offer: (request) =>
              Effect.sync(() => {
                continuationRequests.push(request);
              }),
          },
        });
        const threadId = ThreadId.make("thread-acp-staggered-midturn-keep-until-last");
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const modelSelection = { instanceId, model: "default" } as const;
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(
            "provider-session-acp-staggered-midturn-keep-until-last",
          ),
          modelSelection,
          runtimePolicy,
        });
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped,
        );
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        yield* runtime
          .startTurn(
            makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 1 }),
          )
          .pipe(Effect.forkScoped);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        assert.isDefined(sessionUpdateHandler);
        const applyMutation = capturedMutation.current;
        if (applyMutation === null) {
          return yield* Effect.die("registerExtensions must capture applyBackgroundTaskMutation");
        }

        for (const [toolCallId, title] of [
          ["tool-call-monitor-a", "Monitor: staggered A"],
          ["tool-call-monitor-b", "Monitor: staggered B"],
        ] as const) {
          yield* sessionUpdateHandler!({
            sessionId: "mock-session-1",
            update: {
              sessionUpdate: "tool_call",
              toolCallId,
              title,
              kind: "execute",
              status: "pending",
              rawInput: {},
            },
          });
          yield* sessionUpdateHandler!({
            sessionId: "mock-session-1",
            update: {
              sessionUpdate: "tool_call_update",
              toolCallId,
              status: "in_progress",
            },
          });
        }
        yield* applyMutation({
          sessionId: "mock-session-1",
          taskId: "task-monitor-a",
          status: "running",
        });
        yield* applyMutation({
          sessionId: "mock-session-1",
          taskId: "task-monitor-b",
          status: "running",
        });
        yield* applyMutation({
          sessionId: "mock-session-1",
          taskId: "task-monitor-a",
          status: "completed",
        });
        assert.lengthOf(
          continuationRequests,
          0,
          "pre-settle unhandled completion must not offer while the turn is active",
        );

        yield* Deferred.succeed(promptGate, { stopReason: "end_turn" });
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: ACP_TEST_DRIVER,
          nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:1"),
        });
        let terminalStatus: string | null = null;
        while (terminalStatus === null) {
          const event = yield* Queue.take(events);
          if (event.type === "turn.terminal" && event.providerTurnId === providerTurnId) {
            terminalStatus = event.status;
          }
        }
        assert.equal(terminalStatus, "completed");
        assert.lengthOf(
          continuationRequests,
          0,
          "finalize must not offer while B is still running",
        );

        // An ancestor update uses this same app-owned wake shape. It must
        // preserve A's unreported completion until B can offer continuation.
        yield* runtime
          .startTurn(
            makeTurnInput({
              threadId,
              providerThread,
              instanceId,
              runtimePolicy,
              now,
              ordinal: 2,
              messageCreatedBy: "agent",
              messageCreationSource: "server",
              messageText: '[From thread child "Build child"]\n\nThe review is ready.',
            }),
          )
          .pipe(Effect.forkScoped);
        const noticeTurnId = idAllocator.derive.providerTurn({
          driver: ACP_TEST_DRIVER,
          nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:2"),
        });
        let noticeTerminal = false;
        while (!noticeTerminal) {
          const event = yield* Queue.take(events);
          noticeTerminal = event.type === "turn.terminal" && event.providerTurnId === noticeTurnId;
        }
        assert.lengthOf(continuationRequests, 0, "the notice must not claim B finished");

        // B ends post-finalize via mutation-only end-notice (fails
        // acpPostSettleWakeEvidence: extractBackgroundToolMutation matches).
        // Without kept midTurn marks this path would neither buffer nor offer.
        const bEndNotice = {
          sessionId: "mock-session-1",
          update: {
            sessionUpdate: "user_message_chunk" as const,
            content: {
              type: "text" as const,
              text: 'Monitor "task-monitor-b" ended: [monitor ended: exit 0]',
            },
          },
        };
        assert.isFalse(
          acpPostSettleWakeEvidence(bEndNotice, {
            extractBackgroundToolMutation: (text) =>
              text.includes('Monitor "task-monitor-b" ended')
                ? [{ taskId: "task-monitor-b", status: "completed", appendOutput: "" }]
                : [],
          }),
          "mutation-only end-notice must not count as post-settle wake evidence",
        );
        yield* sessionUpdateHandler!(bEndNotice);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;
        assert.lengthOf(
          continuationRequests,
          1,
          "exactly one continuation when the last running task ends post-finalize with kept midTurn marks",
        );
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect(
    "pre-settle ext completion ends the row and offers one continuation, not a second for its late report",
    () =>
      Effect.gen(function* () {
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const idAllocator = yield* IdAllocator.IdAllocatorV2;
        const path = yield* Path.Path;
        const selfInvocation = yield* resolveSelfInvocation();
        const mockAgentPath = yield* path.fromFileUrl(
          new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
        );
        const protocolEvents = yield* Queue.bounded<EffectAcpProtocol.AcpProtocolLogEvent>(256);
        const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
          [];
        type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
        let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
        const promptStarted = yield* Deferred.make<void>();
        const offered =
          yield* Queue.unbounded<ProviderContinuationRequests.ProviderContinuationRequest>();
        const promptGate = yield* Deferred.make<EffectAcpSchema.PromptResponse>();
        const capturedMutation: {
          current:
            | ((mutation: {
                readonly sessionId: string;
                readonly taskId: string;
                readonly status: "running" | "completed" | "failed";
                readonly report?: { readonly kind: "monitor"; readonly label: string };
              }) => Effect.Effect<void>)
            | null;
        } = { current: null };
        const instanceId = ProviderInstanceId.make("acp-test");
        const adapter = yield* makeAcpAdapter({
          instanceId,
          flavor: {
            driver: ACP_TEST_DRIVER,
            capabilities: AcpProviderCapabilities,
            deferFinalizeForBackgroundWork: true,
            enablePostSettleContinuation: true,
            extractBackgroundTaskId: (toolCall) =>
              toolCall.toolCallId === "tool-call-monitor-1" ? "task-monitor-1" : undefined,
            extractBackgroundToolMutation: (text) =>
              text.includes('Monitor "task-monitor-1" ended')
                ? [{ taskId: "task-monitor-1", status: "completed", appendOutput: "" }]
                : [],
            registerExtensions: (context) =>
              Effect.sync(() => {
                capturedMutation.current = context.applyBackgroundTaskMutation;
              }),
            makeRuntime: makeMockRuntime({
              childProcessSpawner,
              mockAgentPath,
              environment: { T3_ACP_HANG_PROMPT_FOREVER: "1" },
              protocolEvents,
              wrapRuntime: (runtime) => ({
                ...runtime,
                handleSessionUpdate: (handler) =>
                  Effect.sync(() => {
                    sessionUpdateHandler = handler;
                  }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
                prompt: () =>
                  Deferred.succeed(promptStarted, undefined).pipe(
                    Effect.andThen(Deferred.await(promptGate)),
                  ),
              }),
            }),
          },
          selfInvocation,
          continuationRequests: {
            offer: (request) =>
              Effect.sync(() => {
                continuationRequests.push(request);
              }).pipe(Effect.andThen(Queue.offer(offered, request))),
          },
        });
        const threadId = ThreadId.make("thread-acp-pre-settle-arm-cleared-by-report");
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const modelSelection = { instanceId, model: "default" } as const;
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make(
            "provider-session-acp-pre-settle-arm-cleared-by-report",
          ),
          modelSelection,
          runtimePolicy,
        });
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped,
        );
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        yield* runtime
          .startTurn(
            makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 1 }),
          )
          .pipe(Effect.forkScoped);
        yield* Deferred.await(promptStarted);
        assert.isDefined(sessionUpdateHandler);
        const applyMutation = capturedMutation.current;
        if (applyMutation === null) {
          return yield* Effect.die("registerExtensions must capture applyBackgroundTaskMutation");
        }

        yield* sessionUpdateHandler!({
          sessionId: "mock-session-1",
          update: {
            sessionUpdate: "tool_call",
            toolCallId: "tool-call-monitor-1",
            title: "Monitor: pre-settle complete",
            kind: "execute",
            status: "pending",
            rawInput: {},
          },
        });
        yield* sessionUpdateHandler!({
          sessionId: "mock-session-1",
          update: {
            sessionUpdate: "tool_call_update",
            toolCallId: "tool-call-monitor-1",
            status: "in_progress",
          },
        });
        yield* applyMutation({
          sessionId: "mock-session-1",
          taskId: "task-monitor-1",
          status: "running",
        });
        yield* applyMutation({
          sessionId: "mock-session-1",
          taskId: "task-monitor-1",
          status: "completed",
          report: { kind: "monitor", label: "pre-settle complete" },
        });
        assert.lengthOf(
          continuationRequests,
          0,
          "pre-settle unhandled completion must not offer while the turn is active",
        );

        yield* Deferred.succeed(promptGate, { stopReason: "end_turn" });
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: ACP_TEST_DRIVER,
          nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:1"),
        });
        let monitorStatus: string | null = null;
        let terminalStatus: string | null = null;
        while (terminalStatus === null) {
          const event = yield* Queue.take(events);
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "tool-call-monitor-1"
          ) {
            monitorStatus = event.turnItem.status;
          }
          if (event.type === "turn.terminal" && event.providerTurnId === providerTurnId) {
            terminalStatus = event.status;
          }
        }
        assert.equal(monitorStatus, "completed", "the structured end must finish the Monitor row");
        assert.equal(terminalStatus, "completed");
        yield* Queue.take(offered);
        assert.lengthOf(
          continuationRequests,
          1,
          "an unread pre-settle end offers one continuation after finalize",
        );
        // A delegated task treats a Monitor wake as no new work, so the
        // continuation must name the Monitor, not a generic background task.
        assert.equal(continuationRequests[0]?.notification?.source.kind, "monitor");

        yield* sessionUpdateHandler!({
          sessionId: "mock-session-1",
          update: {
            sessionUpdate: "agent_message_chunk",
            content: { type: "text", text: "Monitor finished. MONITOR_REPORT_TOKEN" },
          },
        });
        yield* sessionUpdateHandler!({
          sessionId: "mock-session-1",
          update: {
            sessionUpdate: "user_message_chunk",
            content: {
              type: "text",
              text: 'Monitor "task-monitor-1" ended: [monitor ended: exit 0]',
            },
          },
        });

        assert.lengthOf(continuationRequests, 1, "late frames must reuse the offered continuation");
        // The root already completed. Its late report stays buffered until the
        // offered continuation attaches and drains it without another prompt.
        const continuationInput = makeTurnInput({
          threadId,
          providerThread,
          instanceId,
          runtimePolicy,
          now: yield* DateTime.now,
          ordinal: 2,
          messageCreatedBy: "agent",
          messageCreationSource: "provider",
          messageText: continuationRequests[0]!.notification!.summary,
        });
        const continuationProviderTurnId = idAllocator.derive.providerTurn({
          driver: ACP_TEST_DRIVER,
          nativeTurnId: acpScopedNativeId(instanceId, "mock-session-1:turn:2"),
        });
        yield* runtime.startTurn(continuationInput);

        let reportSeen = false;
        let reportMessageSeen = false;
        while (!reportSeen || !reportMessageSeen) {
          const event = yield* Queue.take(events);
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.type === "assistant_message" &&
            event.turnItem.text.includes("MONITOR_REPORT_TOKEN")
          ) {
            assert.equal(event.turnItem.providerTurnId, continuationProviderTurnId);
            assert.equal(event.turnItem.runId, continuationInput.runId);
            assert.equal(event.turnItem.text, "Monitor finished. MONITOR_REPORT_TOKEN");
            reportSeen = true;
          }
          if (
            event.type === "message.updated" &&
            event.message.text.includes("MONITOR_REPORT_TOKEN")
          ) {
            assert.equal(event.message.runId, continuationInput.runId);
            assert.equal(event.message.role, "assistant");
            assert.equal(event.message.text, "Monitor finished. MONITOR_REPORT_TOKEN");
            reportMessageSeen = true;
          }
          assert.notEqual(
            event.type,
            "turn.terminal",
            "the continuation must stay open until the buffered report projects",
          );
        }
        assert.isTrue(reportSeen, "injected report must project into the held continuation turn");
        assert.isTrue(reportMessageSeen, "the continuation must retain the report message");

        yield* TestClock.adjust("60 seconds");
        let continuationTerminalStatus: string | null = null;
        while (continuationTerminalStatus === null) {
          const event = yield* Queue.take(events);
          if (event.type === "turn.terminal") {
            assert.equal(event.providerTurnId, continuationProviderTurnId);
            continuationTerminalStatus = event.status;
          }
        }
        assert.equal(continuationTerminalStatus, "completed");
        assert.lengthOf(
          continuationRequests,
          1,
          "the late report and end notice add no second continuation",
        );
      }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect.each([
    { status: "completed" as const, exitCode: 0 },
    { status: "failed" as const, exitCode: 1 },
  ])(
    "retains early Grok $status command completion across sparse notifications and replayed ACKs",
    ({ status, exitCode }) =>
      Effect.gen(function* () {
        const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const selfInvocation = yield* resolveSelfInvocation();
        const mockAgentPath = yield* bundledMockAgentPath;
        type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
        let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
        let taskCompleted:
          | ((payload: unknown) => Effect.Effect<void, EffectAcpErrors.AcpError>)
          | undefined;
        const promptStarted = yield* Deferred.make<void>();
        const promptGate = yield* Deferred.make<EffectAcpSchema.PromptResponse>();
        const promptHeld = yield* Deferred.make<void>();
        const finalizeScheduled = yield* Deferred.make<Duration.Input>();
        const continuationOffered = yield* Deferred.make<void>();
        const continuationRequests: Array<ProviderContinuationRequests.ProviderContinuationRequest> =
          [];
        const instanceId = ProviderInstanceId.make("acp-test");
        const grokFlavor = makeGrokAcpAdapterFlavor(
          {
            instanceId,
            settings: DEFAULT_GROK_SETTINGS,
            environment: {},
            hostPlatform: yield* HostProcess.Platform,
            selfInvocation,
          },
          yield* HostProcess.HomeDirectory,
        );
        const adapter = yield* makeAcpAdapter({
          instanceId,
          selfInvocation,
          testHooks: {
            afterPromptSettledWithBackgroundWork: () =>
              Deferred.succeed(promptHeld, undefined).pipe(Effect.asVoid),
            onDeferredFinalizeScheduled: (debounce) =>
              Deferred.succeed(finalizeScheduled, debounce).pipe(Effect.asVoid),
          },
          flavor: {
            driver: ACP_TEST_DRIVER,
            capabilities: AcpProviderCapabilities,
            enablePostSettleContinuation: true,
            deferFinalizeForBackgroundWork: true,
            normalizeToolCall: grokFlavor.normalizeToolCall!,
            extractBackgroundTaskId: grokFlavor.extractBackgroundTaskId!,
            isBackgroundCommandTool: grokFlavor.isBackgroundCommandTool!,
            registerExtensions: ({ runtime, applyBackgroundTaskMutation }) =>
              registerXAiBackgroundTaskTracking(runtime, applyBackgroundTaskMutation),
            makeRuntime: makeMockRuntime({
              childProcessSpawner,
              mockAgentPath,
              wrapRuntime: (runtime) => ({
                ...runtime,
                handleSessionUpdate: (handler) =>
                  Effect.sync(() => {
                    sessionUpdateHandler = handler;
                  }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
                handleExtNotification: (method, schema, handler) =>
                  Effect.sync(() => {
                    if (method === "x.ai/task_completed") {
                      taskCompleted = (payload) =>
                        handler(Schema.decodeUnknownSync(schema)(payload));
                    }
                  }).pipe(Effect.andThen(runtime.handleExtNotification(method, schema, handler))),
                prompt: () =>
                  Deferred.succeed(promptStarted, undefined).pipe(
                    Effect.andThen(Deferred.await(promptGate)),
                  ),
              }),
            }),
          },
          continuationRequests: {
            offer: (request) =>
              Effect.sync(() => continuationRequests.push(request)).pipe(
                Effect.andThen(Deferred.succeed(continuationOffered, undefined)),
                Effect.asVoid,
              ),
          },
        });
        const threadId = ThreadId.make("thread-acp-early-command");
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: process.cwd(),
        });
        const modelSelection = { instanceId, model: "default" } as const;
        const runtime = yield* adapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-acp-early-command"),
          modelSelection,
          runtimePolicy,
        });
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped,
        );
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
        });
        const now = yield* DateTime.now;
        yield* runtime
          .startTurn(
            makeTurnInput({ threadId, providerThread, instanceId, runtimePolicy, now, ordinal: 1 }),
          )
          .pipe(Effect.forkScoped);
        yield* Deferred.await(promptStarted);
        assert.isDefined(sessionUpdateHandler);
        assert.isDefined(taskCompleted);
        const update = (update: EffectAcpSchema.SessionUpdate) =>
          sessionUpdateHandler!({ sessionId: "mock-session-1", update });
        const complete = (taskId: string, snapshot?: { output?: string; exit_code?: number }) =>
          taskCompleted!({
            sessionId: "mock-session-1",
            update: { sessionUpdate: "task_completed", task_id: taskId, task_snapshot: snapshot },
          });
        for (const taskId of ["early", "blocker"]) {
          yield* update({
            sessionUpdate: "tool_call",
            toolCallId: taskId,
            title: `Run ${taskId}`,
            kind: "execute",
            status: "completed",
            rawInput: { command: `echo ${taskId}` },
            rawOutput: { type: "BackgroundTaskStarted", task_id: taskId },
          });
        }
        // Progress removes the ACK carrying the task identity before a reportless completion.
        yield* update({
          sessionUpdate: "tool_call_update",
          toolCallId: "early",
          status: "in_progress",
          rawOutput: { type: "Text", text: "Command progress" },
        });
        yield* complete("early", { exit_code: exitCode, output: "EARLY_BG_DONE\n" });
        // The real decoder treats this exit-code-free duplicate as completed, even after failure.
        yield* complete("early");
        assert.lengthOf(continuationRequests, 0);

        let backgroundItem: ProviderAdapter.ProviderAdapterEvent | undefined;
        let checkpoint = 0;
        const assertCommand = Effect.fnUntraced(function* (expectedStatus: string, output: string) {
          const title = `Checkpoint ${++checkpoint}`;
          // A later tool event fences the emitted updates without waiting for a terminal that may never come.
          yield* update({ sessionUpdate: "tool_call_update", toolCallId: "blocker", title });
          while (true) {
            const event = yield* Queue.take(events);
            if (event.type !== "turn_item.updated") continue;
            if (event.turnItem.nativeItemRef?.nativeId === "early") backgroundItem = event;
            if (
              event.turnItem.nativeItemRef?.nativeId === "blocker" &&
              event.turnItem.title === title
            )
              break;
          }
          assert.equal(backgroundItem?.type, "turn_item.updated");
          if (backgroundItem?.type !== "turn_item.updated") return;
          assert.equal(backgroundItem.turnItem.status, expectedStatus);
          assert.equal(backgroundItem.turnItem.type, "command_execution");
          if (backgroundItem.turnItem.type === "command_execution") {
            assert.equal(backgroundItem.turnItem.output ?? "", output);
          }
        });
        yield* Deferred.succeed(promptGate, { stopReason: "end_turn" });
        yield* Deferred.await(promptHeld);
        yield* assertCommand(status, "EARLY_BG_DONE\n");
        assert.lengthOf(continuationRequests, 0, "the other command still holds the root open");

        const replayAck = () =>
          update({
            sessionUpdate: "tool_call_update",
            toolCallId: "early",
            status: "completed",
            rawOutput: { type: "BackgroundTaskStarted", task_id: "early" },
          });
        yield* replayAck();
        yield* assertCommand(status, "EARLY_BG_DONE\n");
        // Sparse ACP updates must retain the command result after projection replaces the ACK.
        for (const sparseStatus of ["completed", "in_progress"] as const) {
          yield* update({
            sessionUpdate: "tool_call_update",
            toolCallId: "early",
            status: sparseStatus,
          });
          yield* assertCommand(status, "EARLY_BG_DONE\n");
        }
        if (status === "completed") {
          for (const output of ["", "UPDATED_OUTPUT\n"]) {
            yield* complete("early", { output });
            yield* replayAck();
            yield* assertCommand(status, output);
          }
        }
        yield* complete("blocker", { exit_code: 0, output: "BLOCKER_DONE\n" });
        yield* TestClock.adjust(yield* Deferred.await(finalizeScheduled));
        while (true) {
          const event = yield* Queue.take(events);
          if (event.type !== "turn.terminal") continue;
          assert.equal(event.status, "completed");
          break;
        }
        yield* Deferred.await(continuationOffered);
        yield* complete("early");
        yield* complete("blocker");
        assert.lengthOf(
          continuationRequests,
          1,
          "duplicate completions must not offer another continuation",
        );
      }).pipe(Effect.provide(layerTest)),
  );

  // A dev server started as a background shell never exits, so it must not hold the root turn.
  const startGrokBackgroundShellTurn = Effect.fnUntraced(function* (name: string) {
    const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const path = yield* Path.Path;
    const selfInvocation = yield* resolveSelfInvocation();
    const mockAgentPath = yield* path.fromFileUrl(
      new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
    );
    type RuntimeService = AcpSessionRuntime.AcpSessionRuntime["Service"];
    let sessionUpdateHandler: Parameters<RuntimeService["handleSessionUpdate"]>[0] | undefined;
    let taskCompleted:
      | ((payload: unknown) => Effect.Effect<void, EffectAcpErrors.AcpError>)
      | undefined;
    const promptStarted = yield* Deferred.make<void>();
    const promptGate = yield* Deferred.make<EffectAcpSchema.PromptResponse>();
    const promptHeld = yield* Deferred.make<void>();
    const finalizeScheduled = yield* Deferred.make<Duration.Input>();
    const instanceId = ProviderInstanceId.make("acp-test");
    const grokFlavor = makeGrokAcpAdapterFlavor(
      {
        instanceId,
        settings: DEFAULT_GROK_SETTINGS,
        environment: {},
        hostPlatform: yield* HostProcess.Platform,
        selfInvocation,
      },
      yield* HostProcess.HomeDirectory,
    );
    const adapter = yield* makeAcpAdapter({
      instanceId,
      selfInvocation,
      testHooks: {
        afterPromptSettledWithBackgroundWork: () =>
          Deferred.succeed(promptHeld, undefined).pipe(Effect.asVoid),
        onDeferredFinalizeScheduled: (debounce) =>
          Deferred.succeed(finalizeScheduled, debounce).pipe(Effect.asVoid),
      },
      flavor: {
        driver: ACP_TEST_DRIVER,
        capabilities: AcpProviderCapabilities,
        enablePostSettleContinuation: true,
        deferFinalizeForBackgroundWork: grokFlavor.deferFinalizeForBackgroundWork!,
        normalizeToolCall: grokFlavor.normalizeToolCall!,
        extractBackgroundTaskId: grokFlavor.extractBackgroundTaskId!,
        isBackgroundCommandTool: grokFlavor.isBackgroundCommandTool!,
        isPersistentBackgroundTool: grokFlavor.isPersistentBackgroundTool!,
        registerExtensions: ({ runtime, applyBackgroundTaskMutation }) =>
          registerXAiBackgroundTaskTracking(runtime, applyBackgroundTaskMutation),
        makeRuntime: makeMockRuntime({
          childProcessSpawner,
          mockAgentPath,
          wrapRuntime: (runtime) => ({
            ...runtime,
            handleSessionUpdate: (handler) =>
              Effect.sync(() => {
                sessionUpdateHandler = handler;
              }).pipe(Effect.andThen(runtime.handleSessionUpdate(handler))),
            handleExtNotification: (method, schema, handler) =>
              Effect.sync(() => {
                if (method === "x.ai/task_completed") {
                  taskCompleted = (payload) => handler(Schema.decodeUnknownSync(schema)(payload));
                }
              }).pipe(Effect.andThen(runtime.handleExtNotification(method, schema, handler))),
            prompt: () =>
              Deferred.succeed(promptStarted, undefined).pipe(
                Effect.andThen(Deferred.await(promptGate)),
              ),
          }),
        }),
      },
    });
    const threadId = ThreadId.make(`thread-acp-${name}`);
    const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
      runtimeMode: "full-access",
      interactionMode: "default",
      cwd: process.cwd(),
    });
    const modelSelection = { instanceId, model: "default" } as const;
    const runtime = yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make(`provider-session-acp-${name}`),
      modelSelection,
      runtimePolicy,
    });
    const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
    yield* runtime.events.pipe(
      Stream.runForEach((event) => Queue.offer(events, event)),
      Effect.forkScoped,
    );
    const providerThread = yield* runtime.ensureThread({
      threadId,
      modelSelection,
      runtimePolicy,
    });
    const turnInput = makeTurnInput({
      threadId,
      providerThread,
      instanceId,
      runtimePolicy,
      now: yield* DateTime.now,
    });
    yield* runtime.startTurn(turnInput).pipe(Effect.forkScoped);
    yield* Deferred.await(promptStarted);
    assert.isDefined(sessionUpdateHandler);
    assert.isDefined(taskCompleted);
    const update = (update: EffectAcpSchema.SessionUpdate) =>
      sessionUpdateHandler!({ sessionId: "mock-session-1", update });
    const complete = (taskId: string, snapshot?: { output?: string; exit_code?: number }) =>
      taskCompleted!({
        sessionId: "mock-session-1",
        update: { sessionUpdate: "task_completed", task_id: taskId, task_snapshot: snapshot },
      });
    const startDevServer = Effect.gen(function* () {
      yield* update({
        sessionUpdate: "tool_call",
        toolCallId: "call-dev-server",
        title: "run_terminal_command",
        kind: "execute",
        status: "in_progress",
        rawInput: { command: "vp run dev" },
      });
      yield* update({
        sessionUpdate: "tool_call_update",
        toolCallId: "call-dev-server",
        status: "completed",
        rawOutput: {
          type: "BackgroundTaskStarted",
          task_id: "call-dev-server",
          task_type: "bash",
          status: "running",
          command: "vp run dev",
        },
      });
    });
    /** Settles the prompt and returns the dev server rows emitted up to the turn terminal. */
    const settle = Effect.gen(function* () {
      const rows: Array<OrchestrationV2TurnItem> = [];
      const takeTerminal = Effect.gen(function* () {
        while (true) {
          const event = yield* Queue.take(events);
          if (
            event.type === "turn_item.updated" &&
            event.turnItem.nativeItemRef?.nativeId === "call-dev-server"
          )
            rows.push(event.turnItem);
          if (event.type === "turn.terminal") return event.status;
        }
      });
      yield* Deferred.succeed(promptGate, { stopReason: "end_turn" });
      const status = yield* Effect.raceAll([
        takeTerminal,
        Deferred.await(finalizeScheduled).pipe(
          Effect.flatMap(TestClock.adjust),
          Effect.andThen(takeTerminal),
        ),
        // The hold never ends on its own, so report it instead of waiting forever.
        Deferred.await(promptHeld).pipe(Effect.as("held open by the background shell")),
      ]);
      return { status, rows };
    });
    /** Dev server rows emitted before a usage update fences them. */
    const takeRows = Effect.gen(function* () {
      yield* update({ sessionUpdate: "usage_update", used: 10, size: 100 });
      const rows: Array<OrchestrationV2TurnItem> = [];
      while (true) {
        const event = yield* Queue.take(events);
        if (event.type === "provider_thread.updated") return rows;
        if (
          event.type === "turn_item.updated" &&
          event.turnItem.nativeItemRef?.nativeId === "call-dev-server"
        )
          rows.push(event.turnItem);
      }
    });
    return { update, complete, startDevServer, settle, takeRows, runId: turnInput.runId };
  });

  it.effect("completes a settled Grok turn while a background shell keeps running", () =>
    Effect.gen(function* () {
      const harness = yield* startGrokBackgroundShellTurn("grok-dev-server");
      yield* harness.startDevServer;
      yield* harness.update({
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "The dev server is running." },
      });
      assert.equal((yield* harness.settle).status, "completed");
    }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect("keeps a streaming Grok background shell running on its run after settling", () =>
    Effect.gen(function* () {
      const harness = yield* startGrokBackgroundShellTurn("grok-dev-server-progress");
      yield* harness.startDevServer;
      // Progress replaces the BackgroundTaskStarted output that carried the task identity.
      yield* harness.update({
        sessionUpdate: "tool_call_update",
        toolCallId: "call-dev-server",
        status: "in_progress",
        rawOutput: { type: "Text", text: "VITE ready\n" },
      });
      const settled = yield* harness.settle;
      assert.equal(settled.status, "completed");
      assert.notInclude(
        settled.rows.map((row) => row.status),
        "completed",
        "the running dev server was finalized as a foreground tool",
      );

      yield* harness.update({
        sessionUpdate: "tool_call_update",
        toolCallId: "call-dev-server",
        status: "in_progress",
        rawOutput: { type: "Text", text: "VITE ready\nhmr update\n" },
      });
      yield* harness.complete("call-dev-server", { exit_code: 0, output: "DEV_SERVER_DONE\n" });
      const row = (yield* harness.takeRows).at(-1);
      assert.equal(row?.status, "completed");
      assert.equal(row?.runId, harness.runId);
      assert.equal(row?.type === "command_execution" ? row.output : undefined, "DEV_SERVER_DONE\n");
    }).pipe(Effect.provide(layerTest), Effect.scoped),
  );

  it.effect("applies a richer Grok background shell failure after a sparse completion", () =>
    Effect.gen(function* () {
      const harness = yield* startGrokBackgroundShellTurn("grok-dev-server-failure");
      yield* harness.startDevServer;
      assert.equal((yield* harness.settle).status, "completed");

      yield* harness.complete("call-dev-server");
      yield* harness.complete("call-dev-server", { exit_code: 1, output: "EADDRINUSE\n" });
      const row = (yield* harness.takeRows).at(-1);
      assert.equal(row?.status, "failed");
      assert.equal(row?.runId, harness.runId);
      assert.equal(row?.type === "command_execution" ? row.output : undefined, "EADDRINUSE\n");
    }).pipe(Effect.provide(layerTest), Effect.scoped),
  );
});
