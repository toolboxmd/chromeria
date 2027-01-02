import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadBare } from "@t3tools/contracts/bareLaunch";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  defaultAcpInitializeResult,
  makeFakeAcpRuntime,
  type FakeAcpRuntimeController,
} from "@t3tools/provider-acp/testing";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import {
  type AntigravityAdapterRuntimeInput,
  makeAntigravityAdapter,
} from "./AntigravityAdapter.ts";
import { makeCommandGate } from "./AntigravityBareAdapter.ts";

const instanceId = ProviderInstanceId.make("antigravity-bare-test");
const threadId = ThreadId.make("thread-antigravity-bare");
const providerSessionId = ProviderSessionId.make("provider-session-antigravity-bare");
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const NATIVE_COMMANDS = ["compact", "plan", "learn", "usage"];

const openHarness = Effect.fn("openAntigravityBareHarness")(function* (options: {
  readonly bare?: ThreadBare;
  /** Commands `agy` advertises once the session exists. */
  readonly commands?: ReadonlyArray<string>;
  /** What `agy` logs while it creates the session; null leaves no log. */
  readonly log?: ((agentName: string | undefined) => string) | null;
}) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const inputs: Array<AntigravityAdapterRuntimeInput> = [];
  const controllers: Array<FakeAcpRuntimeController> = [];
  const publishedEvents: Array<string> = [];
  const profileDirectory = yield* fileSystem.makeTempDirectoryScoped();
  yield* (yield* McpProviderSessions.McpProviderSessions).set({
    environmentId: EnvironmentId.make("environment-bare"),
    threadId,
    providerSessionId,
    providerInstanceId: instanceId,
    endpoint: "http://127.0.0.1:1/mcp",
    authorizationHeader: "Bearer bare-test",
    browserToolsAvailable: true,
  });
  const adapter = yield* makeAntigravityAdapter({
    instanceId,
    selfInvocation: yield* resolveSelfInvocation(),
    withProcess: (_stop, task) => task,
    defaultModel: Effect.undefined,
    supportsNativeGoals: Effect.succeed(true),
    profileDirectory,
    onSessionEvent: (event) => Effect.sync(() => void publishedEvents.push(event._tag)),
    makeRuntime: Effect.fn("AntigravityBareTest.makeRuntime")(
      function* (input: AntigravityAdapterRuntimeInput) {
        inputs.push(input);
        const logFile = input.profileMcpLogFile!;
        if (options.log !== null) {
          yield* fileSystem.makeDirectory(path.dirname(logFile), { recursive: true });
          yield* fileSystem.writeFileString(
            logFile,
            options.log?.(input.bare?.agentName) ?? "I1224 server started\n",
          );
        }
        const fake = yield* makeFakeAcpRuntime({
          sessionId: "native-bare",
          initializeResult: defaultAcpInitializeResult({
            agentInfo: { name: "Antigravity ACP Server", version: "1.5.32" },
            agentCapabilities: {
              loadSession: true,
              mcpCapabilities: { http: true },
              promptCapabilities: { image: true, audio: false, embeddedContext: true },
            },
          }),
          onPrompt: () => Effect.succeed({ stopReason: "end_turn" as const }),
        });
        controllers.push(fake.controller);
        yield* Effect.addFinalizer(() => fake.controller.close());
        const runtime = fake.attach(input);
        return {
          ...runtime,
          start: () =>
            runtime
              .start()
              .pipe(
                Effect.tap(() =>
                  options.commands === undefined
                    ? Effect.void
                    : fake.controller.emitAvailableCommands(
                        options.commands.map((name) => ({ name, description: name })),
                      ),
                ),
              ),
        };
      },
      Effect.catchTags({ PlatformError: Effect.die }),
    ),
  });
  const harness = yield* AdapterHarness.open(adapter, {
    threadId,
    providerSessionId,
    modelSelection: { instanceId, model: "gemini-test-low" },
    runtimeMode: "full-access",
    ...(options.bare === undefined ? {} : { runtimePolicy: { bare: options.bare } }),
  });
  return {
    harness,
    inputs,
    publishedEvents,
    profileDirectory,
    prompts: () => controllers.flatMap((controller) => controller.prompts()),
  };
});

const layer = AdapterHarness.testLayer();

describe("Antigravity bare sessions", () => {
  it.effect("runs in a private profile with only the message, and reports what it observed", () =>
    Effect.gen(function* () {
      const host = yield* ProviderHost.ProviderHost;
      const agy = yield* openHarness({ bare: { additions: [] }, commands: NATIVE_COMMANDS });
      const thread = yield* agy.harness.ensureThread();
      const { terminal } = yield* thread.turn("only this");
      assert.equal(terminal.status, "completed");
      assert.deepEqual(
        agy.prompts().map(({ prompt }) => prompt),
        [[{ type: "text", text: "only this" }]],
      );

      const input = agy.inputs[0]!;
      const home = input.bare!.profileDirectory;
      assert.isTrue(home.startsWith(`${host.paths.stateDir}/bare/${instanceId}/antigravity/`));
      assert.isTrue(input.profileMcpLogFile!.startsWith(home));
      assert.isUndefined(input.sessionSystemPromptAppend);
      assert.deepEqual(input.mcpServers, []);
      // The stripped command list must not replace the one other threads see.
      assert.notInclude(agy.publishedEvents, "AvailableCommandsUpdated");
      assert.isFalse(agy.harness.capabilities.turns.supportsNativeGoals);

      const receipt = yield* agy.harness.session.getBareReceipt!(thread.currentProviderThread());
      assert.deepInclude(receipt.permissions, {
        admitted: "full-access",
        effective: "Antigravity yolo",
      });
      assert.deepEqual(receipt.nativeRecord, {
        harness: "antigravity",
        root: `${home}/antigravity-acp`,
        sessionId: "native-bare",
      });
      assert.include(encodeJson(receipt.planned.controls), input.bare!.agentName);
      assert.include(receipt.knownRetained, "native commands: compact, plan, learn, usage");
      assert.deepEqual(
        receipt.evidence
          .filter(({ status }) => status !== "unobserved")
          .map(({ category, status, identities }) => ({ category, status, identities })),
        [
          {
            category: "slash_commands",
            status: "observed_retained",
            identities: NATIVE_COMMANDS,
          },
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect("keeps normal sessions in the instance profile", () =>
    Effect.gen(function* () {
      const agy = yield* openHarness({ commands: ["goal", ...NATIVE_COMMANDS] });
      yield* (yield* agy.harness.ensureThread()).turn("hello");
      const input = agy.inputs[0]!;
      assert.isUndefined(input.bare);
      assert.isTrue(input.profileMcpLogFile!.startsWith(agy.profileDirectory));
      assert.include(input.sessionSystemPromptAppend, "<pull_request_linking>");
      assert.isUndefined(agy.harness.session.getBareReceipt);
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect.each([
    {
      name: "agy fell back to its default agent",
      log: (agent: string | undefined) =>
        `W1224 session_handlers.go:157] Agent "${agent}" not found, falling back to default\n`,
      detail: "did not load the bare agent",
    },
    { name: "agy left no log to check", log: null, detail: "log could not be read" },
  ])("refuses to open when $name", ({ log, detail }) =>
    Effect.gen(function* () {
      const refused = yield* openHarness({
        bare: { additions: [] },
        commands: NATIVE_COMMANDS,
        log,
      }).pipe(Effect.sandbox, Effect.flip);
      assert.include(Cause.pretty(refused), detail);
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect("sends nothing when agy advertises a command bare should have removed", () =>
    Effect.gen(function* () {
      const agy = yield* openHarness({
        bare: { additions: [] },
        commands: [...NATIVE_COMMANDS, "goal"],
      });
      const thread = yield* agy.harness.ensureThread();
      const refused = yield* thread.startTurn("never sent").pipe(Effect.sandbox, Effect.flip);
      assert.include(Cause.pretty(refused), "should have removed: goal");
      assert.deepEqual(agy.prompts(), []);
      const receipt = yield* agy.harness.session.getBareReceipt!(thread.currentProviderThread());
      assert.equal(
        receipt.evidence.find(({ category }) => category === "slash_commands")?.status,
        "observed_unexpected",
      );
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.effect("refuses the prompt when agy never reports its commands", () =>
    Effect.gen(function* () {
      const gate = yield* makeCommandGate();
      const prompt = yield* gate.beforePrompt.pipe(
        Effect.flip,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* TestClock.adjust("30 seconds");
      assert.include((yield* Fiber.join(prompt)).message, "did not report its commands");
    }),
  );

  it.effect.each([
    // agy cannot reload its tool list mid-turn, so deferral would hide the tool the launch named.
    { name: "a named tool", tool: "preview_open", deferred: false },
    { name: "the whole server", tool: undefined, deferred: true },
  ])("attaches T3's MCP server with $name", ({ tool, deferred }) =>
    Effect.gen(function* () {
      const agy = yield* openHarness({
        bare: {
          additions: [{ type: "mcp", server: "t3-code", ...(tool === undefined ? {} : { tool }) }],
        },
        commands: NATIVE_COMMANDS,
      });
      const thread = yield* agy.harness.ensureThread();
      const input = agy.inputs[0]!;
      assert.deepEqual(input.eagerMcpServers, ["t3-code"]);
      const servers = encodeJson(input);
      assert.include(servers, '"name":"t3-code"');
      assert.equal(servers.includes("deferred-proxy"), deferred);
      const receipt = yield* agy.harness.session.getBareReceipt!(thread.currentProviderThread());
      assert.include(encodeJson(receipt.knownRetained), "list_resources, read_resource");
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );
});
