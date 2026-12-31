import type { BareEvidence, ThreadBare } from "@t3tools/contracts/bareLaunch";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { makeAcpAdapter, type AcpAdapterFlavor } from "@t3tools/provider-acp/server/adapter";
import {
  bareInventoryEvidence,
  bareReceipt,
  bareT3ToolNames,
  namesT3Mcp,
} from "@t3tools/provider-core/server/bareLaunch";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as Digest from "effect/crypto/Digest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as EffectAcpErrors from "effect-acp/errors";

import { antigravityPermissionMode } from "../../provider/acp/AntigravityAcpSupport.ts";
import {
  ANTIGRAVITY_BARE_TOOLS,
  type AntigravityBareHome,
  requireAntigravityBareAgent,
  resolveAntigravityBareHome,
} from "../../provider/antigravityBareProfile.ts";
import type { AntigravityAdapterOptions } from "./AntigravityAdapter.ts";

const DRIVER = ProviderDriverKind.make("antigravity");
/** Built into every `agy acp` session; a default agent advertises many more. */
const NATIVE_COMMANDS = ["compact", "plan", "learn", "usage"] as const;

const refuse = (reason: string) =>
  new EffectAcpErrors.AcpRequestError({ code: -32602, errorMessage: reason });

/** The session's commands are the one inventory `agy` reports before the first prompt. */
export const makeCommandGate = Effect.fn("AntigravityBareAdapter.makeCommandGate")(function* () {
  let reported = yield* Deferred.make<void>();
  let unexpected: ReadonlyArray<string> = [];
  let evidence: ReadonlyArray<BareEvidence> = [];
  return {
    /** Each process reports again. */
    reset: Effect.gen(function* () {
      reported = yield* Deferred.make<void>();
      unexpected = [];
      evidence = [];
    }),
    evidence: () => evidence,
    onAvailableCommandsUpdate: Effect.fn("AntigravityBareAdapter.onAvailableCommandsUpdate")(
      function* (commands, notification) {
        const names = commands.map(({ name }) => name);
        unexpected = names.filter((name) => !NATIVE_COMMANDS.some((native) => native === name));
        evidence = [
          bareInventoryEvidence(
            "slash_commands",
            names,
            NATIVE_COMMANDS,
            `Antigravity available_commands_update ${notification?.sessionId ?? "unknown"}; before session/prompt`,
            true,
          ),
        ];
        yield* Deferred.succeed(reported, undefined);
      },
    ) satisfies AcpAdapterFlavor["onAvailableCommandsUpdate"],
    beforePrompt: Effect.suspend(() => Deferred.await(reported)).pipe(
      Effect.timeoutOption("30 seconds"),
      Effect.flatMap((ready) =>
        Option.isNone(ready)
          ? Effect.fail(refuse("Antigravity bare did not report its commands before the prompt."))
          : unexpected.length > 0
            ? Effect.fail(
                refuse(
                  `Antigravity bare kept commands it should have removed: ${unexpected.join(", ")}.`,
                ),
              )
            : Effect.void,
      ),
    ),
  };
});

/** A bare session is a normal one in a private profile, on a generated agent that adds nothing. */
function bareOptions(
  options: AntigravityAdapterOptions,
  home: AntigravityBareHome,
  fileSystem: FileSystem.FileSystem,
): AntigravityAdapterOptions {
  const { onSessionEvent } = options;
  return {
    ...options,
    profileDirectory: home.profileDirectory,
    // `/goal` is one of the commands bare removes.
    supportsNativeGoals: Effect.succeed(false),
    // The composer's command list comes from normal sessions, not from the stripped one.
    ...(onSessionEvent === undefined
      ? {}
      : {
          onSessionEvent: (event, cwd) =>
            event._tag === "AvailableCommandsUpdated" ? Effect.void : onSessionEvent(event, cwd),
        }),
    makeRuntime: Effect.fn("AntigravityBareAdapter.makeRuntime")(function* ({
      sessionSystemPromptAppend: _,
      ...input
    }) {
      const runtime = yield* options.makeRuntime({ ...input, bare: home });
      return {
        ...runtime,
        start: () =>
          runtime.start().pipe(
            Effect.tap(() =>
              requireAntigravityBareAgent({
                agentName: home.agentName,
                logFile: input.profileMcpLogFile,
              }).pipe(Effect.provideService(FileSystem.FileSystem, fileSystem)),
            ),
          ),
      };
    }),
  };
}

const retained = (bare: ThreadBare) => [
  "Antigravity harness framing and environment block",
  "agent instructions '.'",
  `native tools: ${ANTIGRAVITY_BARE_TOOLS.join(", ")}`,
  ...(namesT3Mcp(bare) ? ["native MCP resource tools: list_resources, read_resource"] : []),
  `native commands: ${NATIVE_COMMANDS.join(", ")}`,
];

/** Adds bare sessions to the Antigravity adapter; every other session opens on `normal`. */
export const withAntigravityBare = Effect.fn("withAntigravityBare")(function* (
  normal: ProviderAdapter.ProviderAdapter["Service"],
  options: AntigravityAdapterOptions,
  makeFlavor: (options: AntigravityAdapterOptions) => AcpAdapterFlavor,
) {
  const context = yield* Effect.context<Effect.Services<ReturnType<typeof makeAcpAdapter>>>();
  const host = yield* ProviderHost.ProviderHost;
  const fileSystem = yield* FileSystem.FileSystem;
  const digest = yield* Digest.Digest;

  const openBareSession = Effect.fn("AntigravityBareAdapter.openSession")(function* (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
    bare: ThreadBare,
  ) {
    const home = yield* resolveAntigravityBareHome({
      stateDir: host.paths.stateDir,
      instanceId: options.instanceId,
      threadId: input.threadId,
    }).pipe(Effect.provideService(Digest.Digest, digest));
    const gate = yield* makeCommandGate();
    const flavor = makeFlavor(bareOptions(options, home, fileSystem));
    const adapter = yield* makeAcpAdapter({
      instanceId: options.instanceId,
      flavor: {
        ...flavor,
        // The deferred list would hide a T3 tool the launch named; the whole server stays deferred.
        deferMcpTools: bareT3ToolNames(bare) === undefined ? "proxy" : false,
        beforePrompt: gate.beforePrompt,
        onAvailableCommandsUpdate: gate.onAvailableCommandsUpdate,
        makeRuntime: (runtimeInput) =>
          gate.reset.pipe(Effect.andThen(flavor.makeRuntime(runtimeInput))),
      },
      selfInvocation: options.selfInvocation,
      ...(options.nativeLogging === undefined ? {} : { nativeLogging: options.nativeLogging }),
      ...(options.continuationRequests === undefined
        ? {}
        : { continuationRequests: options.continuationRequests }),
    }).pipe(Effect.provide(context));
    const session = yield* adapter.openSession(input);
    return {
      ...session,
      getBareReceipt: (thread: OrchestrationV2ProviderThread) =>
        Effect.succeed(
          bareReceipt({
            driver: DRIVER,
            bare,
            mode: input.runtimePolicy.runtimeMode,
            effective: `Antigravity ${antigravityPermissionMode(input.runtimePolicy.runtimeMode)}`,
            controls: [
              "own --gemini-dir with the sign-in linked",
              `--agent ${home.agentName}`,
              "inheritCustomizations: false",
              "excludeDefaultComponents: true",
              "inheritMcp: false, mcpServers: []",
              `tools: ${ANTIGRAVITY_BARE_TOOLS.join(", ")}`,
            ],
            retained: retained(bare),
            root: `${home.profileDirectory}/antigravity-acp`,
            sessionId: thread.nativeThreadRef?.nativeId ?? null,
            evidence: gate.evidence(),
          }),
        ),
    };
  });

  return ProviderAdapter.ProviderAdapter.of({
    ...normal,
    openSession: Effect.fn("ProviderAdapter.ProviderAdapter.openSession")((input) =>
      input.runtimePolicy.bare === undefined
        ? normal.openSession(input)
        : openBareSession(input, input.runtimePolicy.bare),
    ),
  });
});
