import * as SecureRandom from "effect/crypto/SecureRandom";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { bareHome } from "@t3tools/provider-core/server/BareProviderRuntime";
import {
  prepareGrokBare,
  GROK_BARE_TOOLS,
  GROK_BARE_COMMANDS,
  grokBareSessionMeta,
  grokBareHistoryEvidence,
} from "./GrokBareRuntime.ts";
import {
  bareReceipt,
  bareInventoryEvidence,
  namesT3Mcp,
} from "@t3tools/provider-core/server/bareLaunch";
import * as Deferred from "effect/Deferred";
import * as Option from "effect/Option";
import {
  XAiPromptFailureText,
  isXAiTaskCompletedWakeNotification,
  xAiRateLimitedErrorCode,
} from "./xaiAcpExtension.ts";
import { discoverGrokSkills, leadingGrokSkillMention } from "./skills.ts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSelfInvocation, type SelfInvocation } from "@t3tools/shared/nodeRuntime";
import { NonNegativeInt } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProviderCapabilities } from "@t3tools/contracts/orchestrationV2";
import {
  defaultInstanceIdForDriver,
  ProviderDriverKind,
} from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ThreadTokenUsageSnapshot } from "@t3tools/contracts/providerRuntime";
import { GrokSettings } from "../settings.ts";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/compat";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { makeAcpNativeLoggerFactory } from "@t3tools/provider-acp/server/nativeLogging";
import {
  applyGrokAcpModelSelection,
  currentGrokModelIdFromSessionSetup,
  GROK_DEFAULT_MODEL_SLUG,
  grokApprovalOptions,
  makeGrokAcpRuntime,
  resolveGrokAcpBaseModelId,
  sessionModelStateFromInitialize,
} from "./acpSupport.ts";
import { grokReasoningOptionsFromModel } from "./status.ts";
import {
  extractGrokPlanMarkdownFromToolCallData,
  extractXAiAcpBackgroundToolMutation,
  extractXAiAcpSubagentEndNotice,
  extractXAiAcpSubagentUpdate,
  extractXAiAskUserQuestionIdentity,
  extractXAiAskUserQuestions,
  extractXAiBackgroundTaskCompletion,
  extractXAiKilledBackgroundTasks,
  extractXAiMonitorTaskId,
  xAiBackgroundShellTaskId,
  isXAiNonBlockingBackgroundTool,
  isXAiMonitorTool,
  extractXAiExitPlanMarkdown,
  registerXAiSubagentFinished,
  makeXAiAskUserQuestionCancelledResponse,
  makeXAiAskUserQuestionResponse,
  makeXAiExitPlanModeCapturedResponse,
  normalizeXAiAcpToolCallState,
  registerXAiBackgroundTaskTracking,
  XAiAskUserQuestionRequest,
  XAiExitPlanModeRequest,
} from "./xaiAcpExtension.ts";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { acpPermissionDisposition } from "@t3tools/provider-acp/server/clientPolicy";
import { findModelConfigOption } from "@t3tools/provider-acp/server/runtimeModel";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import {
  AcpProviderCapabilities,
  makeAcpAdapter,
  type AcpAdapterExtensionContext,
  type AcpAdapterFlavor,
  type AcpAdapterRuntimeInput,
} from "@t3tools/provider-acp/server/adapter";

const isXAiPromptFailureText = Schema.is(XAiPromptFailureText);

export const GROK_PROVIDER = ProviderDriverKind.make("grok");
const GROK_DRIVER_KIND = GROK_PROVIDER;
export const GROK_DEFAULT_INSTANCE_ID = defaultInstanceIdForDriver(GROK_DRIVER_KIND);
const isAcpRequestError = Schema.is(EffectAcpErrors.AcpRequestError);

export const GrokProviderCapabilitiesV2 = {
  ...AcpProviderCapabilities,
  sessions: {
    ...AcpProviderCapabilities.sessions,
    supportsModelSwitchInSession: true,
    supportsRuntimeModeSwitchInSession: false,
  },
  threads: {
    ...AcpProviderCapabilities.threads,
    canReadThreadSnapshot: true,
    canForkThread: false,
    canForkFromTurn: false,
  },
  subagents: {
    ...AcpProviderCapabilities.subagents,
    supportsSubagents: true,
    exposesSubagentThreadIds: true,
    emitsSubagentLifecycle: true,
  },
  tools: {
    ...AcpProviderCapabilities.tools,
    supportsMcpTools: true,
  },
  checkpointing: {
    ...AcpProviderCapabilities.checkpointing,
    providerCanReadConversationSnapshot: true,
  },
  turns: {
    ...AcpProviderCapabilities.turns,
    // Fork: routine steering soft-cancels and re-prompts, keeping native background children;
    // explicit human Steer and urgent restart interrupt-restart. `_x.ai/interject` stays unused.
  },
} satisfies OrchestrationV2ProviderCapabilities;

const XAI_INTERJECT_METHOD = "_x.ai/interject";
const isXAiInterjectQueued = Schema.is(
  Schema.Struct({ result: Schema.Struct({ status: Schema.Literal("queued") }) }),
);

/** A queued interjection joins the running prompt, so its acceptance is the delivery. */
const grokSteering: NonNullable<AcpAdapterFlavor["steering"]> = {
  send: (runtime, sessionId, text, images) =>
    runtime
      .request(XAI_INTERJECT_METHOD, {
        sessionId,
        text,
        ...(images.length === 0 ? {} : { content: images }),
      })
      .pipe(
        Effect.flatMap((result) =>
          isXAiInterjectQueued(result)
            ? Effect.undefined
            : Effect.fail(
                new EffectAcpErrors.AcpRequestError({
                  code: -32603,
                  errorMessage: "Grok did not queue the interjection.",
                  method: XAI_INTERJECT_METHOD,
                  data: result,
                }),
              ),
        ),
      ),
};

export interface GrokAdapterV2Options {
  readonly instanceId: Parameters<typeof makeAcpAdapter>[0]["instanceId"];
  readonly settings: GrokSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly hostPlatform: NodeJS.Platform;
  readonly selfInvocation: SelfInvocation;
  readonly nativeLogging?: Parameters<typeof makeAcpAdapter>[0]["nativeLogging"];
  readonly continuationRequests?: Parameters<typeof makeAcpAdapter>[0]["continuationRequests"];
  readonly testHooks?: Parameters<typeof makeAcpAdapter>[0]["testHooks"];
  readonly makeRuntime?: (
    input: AcpAdapterRuntimeInput,
  ) => Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"],
    EffectAcpErrors.AcpError,
    ChildProcessSpawner.ChildProcessSpawner | SecureRandom.SecureRandom | Scope.Scope
  >;
  readonly assertComplete?: Effect.Effect<void, EffectAcpErrors.AcpError>;
}

const registerGrokAcpExtensions: NonNullable<AcpAdapterFlavor["registerExtensions"]> = ({
  runtime,
  requestUserInput,
  applyBackgroundTaskMutation,
  finishSubagent,
  captureProposedPlan,
  lastProposedPlanMarkdown,
}) =>
  registerXAiBackgroundTaskTracking(runtime, applyBackgroundTaskMutation).pipe(
    Effect.andThen(registerXAiSubagentFinished(runtime, finishSubagent)),
    Effect.andThen(registerGrokAskUserQuestionExtensions({ runtime, requestUserInput })),
    Effect.andThen(
      registerGrokExitPlanModeExtensions({
        runtime,
        captureProposedPlan,
        lastProposedPlanMarkdown,
      }),
    ),
  );

// Capture the reverse-requested plan, then abandon the native gate to finish the turn.
const registerGrokExitPlanModeExtensions = ({
  runtime,
  captureProposedPlan,
  lastProposedPlanMarkdown,
}: Pick<
  AcpAdapterExtensionContext,
  "runtime" | "captureProposedPlan" | "lastProposedPlanMarkdown"
>) =>
  Effect.forEach(
    ["x.ai/exit_plan_mode", "_x.ai/exit_plan_mode"] as const,
    (method) =>
      runtime.handleExtRequest(method, XAiExitPlanModeRequest, (params) =>
        Effect.gen(function* () {
          const fallback = yield* lastProposedPlanMarkdown;
          yield* captureProposedPlan({
            planMarkdown: extractXAiExitPlanMarkdown(params, fallback),
          });
          return makeXAiExitPlanModeCapturedResponse();
        }),
      ),
    { discard: true },
  );

const registerGrokAskUserQuestionExtensions = ({
  runtime,
  requestUserInput,
}: Pick<AcpAdapterExtensionContext, "runtime" | "requestUserInput">) =>
  Effect.forEach(
    ["x.ai/ask_user_question", "_x.ai/ask_user_question"] as const,
    (method) =>
      runtime.handleExtRequest(method, XAiAskUserQuestionRequest, (params, requestContext) => {
        const identity = extractXAiAskUserQuestionIdentity(params);
        const questions = extractXAiAskUserQuestions(params).map((question) => ({
          ...question,
          options: [...question.options],
        }));
        return requestUserInput(
          {
            nativeItemId: `${identity.sessionId}:xai-question:${identity.toolCallId}`,
            nativeRequestId: identity.toolCallId,
            questions,
          },
          requestContext,
        ).pipe(
          Effect.flatMap(({ acknowledgeNativeResponse, answers }) =>
            Effect.succeed(
              answers === null
                ? makeXAiAskUserQuestionCancelledResponse()
                : makeXAiAskUserQuestionResponse(params, answers),
            ).pipe(Effect.tap(() => acknowledgeNativeResponse)),
          ),
        );
      }),
    { discard: true },
  );

/** Explicit policy overrides launch in ask mode so Grok cannot bypass T3 approval checks. */
export function grokLaunchRuntimeMode(
  runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
): RuntimeMode {
  return runtimePolicy.approvalPolicy === undefined && runtimePolicy.sandboxPolicy === undefined
    ? runtimePolicy.runtimeMode
    : "approval-required";
}

/** The capability id the composer stores Grok's reasoning effort under. */
const GROK_REASONING_EFFORT_OPTION_ID = "reasoningEffort";
const decodeGrokContextMetadata = Schema.decodeUnknownOption(
  Schema.Struct({ totalTokens: NonNegativeInt }),
);

function extractGrokContextUsage(
  notification: EffectAcpSchema.SessionNotification,
): ThreadTokenUsageSnapshot | undefined {
  const metadata = Option.getOrUndefined(decodeGrokContextMetadata(notification._meta));
  return metadata === undefined ? undefined : { usedTokens: metadata.totalTokens };
}

// Protocol 1 sends the effort as `session/set_model` metadata on every call: that response
// carries no config options, so there is no live effort to compare against. Newer protocols
// write the `thought_level` config option after the model switch. An effort the model does
// not offer, or that Grok refuses, is skipped with a warning and Grok's default applies.
const applyGrokSessionModelSelection: NonNullable<AcpAdapterFlavor["applyModelSelection"]> =
  Effect.fn("GrokAdapter.applyModelSelection")(function* ({
    runtime,
    startResult,
    modelSelection,
  }) {
    const requestedModelId = resolveGrokAcpBaseModelId(modelSelection.model);
    const requestedEffort = getModelSelectionStringOptionValue(
      modelSelection,
      GROK_REASONING_EFFORT_OPTION_ID,
    );
    const skipEffort = (detail: string) =>
      Effect.logWarning("Grok session skipped the requested reasoning effort", {
        sessionId: startResult.sessionId,
        reasoningEffort: requestedEffort,
        detail,
      });

    if (startResult.initializeResult.protocolVersion === 1) {
      const setup = startResult.sessionSetupResult;
      const currentModelId = currentGrokModelIdFromSessionSetup(setup);
      const targetModelId =
        requestedModelId === GROK_DEFAULT_MODEL_SLUG ? currentModelId : requestedModelId;
      const targetModel = setup.models?.availableModels.find(
        (model) => model.modelId.trim() === targetModelId,
      );
      const offeredEfforts =
        targetModel === undefined
          ? []
          : grokReasoningOptionsFromModel(targetModel).options.map((option) => option.value);
      const effort =
        requestedEffort !== undefined &&
        (offeredEfforts.length === 0 || offeredEfforts.includes(requestedEffort))
          ? requestedEffort
          : undefined;
      if (requestedEffort !== undefined && effort === undefined) {
        yield* skipEffort(`${targetModelId} does not offer it`);
      }
      const apply = (requestedReasoningEffort: string | undefined) =>
        applyGrokAcpModelSelection({
          runtime,
          currentModelId,
          requestedModelId,
          requestedReasoningEffort,
          mapError: (cause) => cause,
        });
      return yield* effort === undefined
        ? apply(undefined)
        : apply(effort).pipe(
            Effect.catchTags({
              AcpRequestError: (error) =>
                skipEffort(error.message).pipe(Effect.andThen(apply(undefined))),
            }),
          );
    }

    const appliedModelId = yield* applyGrokAcpModelSelection({
      runtime: { setSessionModel: (model) => runtime.setModel(model).pipe(Effect.as({})) },
      currentModelId: findModelConfigOption(yield* runtime.getConfigOptions)?.currentValue,
      requestedModelId,
      mapError: (cause) => cause,
    });
    if (requestedEffort === undefined) {
      return appliedModelId;
    }
    // Read after the model switch: the effort choices belong to the new model.
    const effortOption = (yield* runtime.getConfigOptions).find(
      (option) => option.type === "select" && option.category === "thought_level",
    );
    if (effortOption === undefined) {
      yield* skipEffort("the session has no reasoning effort option");
      return appliedModelId;
    }
    // setConfigOption rejects a value the option does not offer and skips the current one.
    yield* runtime
      .setConfigOption(effortOption.id, requestedEffort)
      .pipe(Effect.catchTags({ AcpRequestError: (error) => skipEffort(error.message) }));
    return appliedModelId;
  });

export function makeGrokAcpAdapterFlavor(
  options: GrokAdapterV2Options,
  homeDirectory: string,
): AcpAdapterFlavor {
  return {
    driver: GROK_PROVIDER,
    runtimeHarness: "Grok",
    capabilities: GrokProviderCapabilitiesV2,
    interruptPromptOnCancel: false,
    // Stop and explicit cut-ins (requestRuntimeRestart) restart the process group so background
    // tasks end too; routine steering cancels softly to preserve background work.
    restartRuntimeAfterInterrupt: true,
    terminateRuntimeProcessGroupOnInterrupt: true,
    // Settled Grok sessions accept concurrent prompts; skip cancel to preserve background subagents.
    preserveRuntimeOnSettledInterrupt: true,
    // Grok accepts image blocks despite advertising promptCapabilities.image:false.
    supportsImagePrompts: true,
    supportsCompaction: true,
    steering: grokSteering,
    extractContextUsage: extractGrokContextUsage,
    // Grok expands only a leading `/name`, while the `$` picker inserts `$name` from the
    // `grok inspect` catalog. Ask that catalog again so other `$` text is left alone.
    rewriteUserText: (text, turnInput) => {
      const mention = leadingGrokSkillMention(text);
      if (mention === undefined) return Effect.succeed(text);
      return discoverGrokSkills(
        options.settings,
        options.environment,
        turnInput.runtimePolicy.cwd ?? undefined,
      ).pipe(
        Effect.map((skills) =>
          skills.some((skill) => skill.enabled && skill.name === mention.name)
            ? `/${mention.name}${mention.rest}`
            : text,
        ),
        Effect.orElseSucceed(() => text),
      );
    },
    resolveModelId: (selection) => resolveGrokAcpBaseModelId(selection.model),
    getModelContextWindow: (selection, session) => {
      if (selection.instanceId !== options.instanceId) return undefined;
      const modelId = resolveGrokAcpBaseModelId(selection.model);
      const models =
        session.sessionSetupResult.models ??
        sessionModelStateFromInitialize(session.initializeResult);
      const window = models?.availableModels.find((model) => model.modelId === modelId)?._meta
        ?.totalContextTokens;
      // contextWindows includes selectable larger windows; totalContextTokens is the default.
      return typeof window === "number" && Number.isSafeInteger(window) && window > 0
        ? window
        : undefined;
    },
    applyModelSelection: applyGrokSessionModelSelection,
    ownedModelOptionIds: [GROK_REASONING_EFFORT_OPTION_ID],
    makeRuntime:
      options.makeRuntime ??
      (({ runtimePolicy, processEnvironment, ...input }) =>
        makeGrokAcpRuntime({
          ...input,
          interruptPromptOnCancel: input.interruptPromptOnCancel ?? false,
          grokSettings: options.settings,
          environment: { ...options.environment, ...processEnvironment },
          runtimeMode: grokLaunchRuntimeMode(runtimePolicy),
        })),
    // Auto prompts represent classifier refusals and must reach the user.
    permissionDisposition: (policy, request) =>
      grokLaunchRuntimeMode(policy) === "auto" ? "ask" : acpPermissionDisposition(policy, request),
    approvalOptions: grokApprovalOptions,
    promptFailure: (cause) =>
      makeProviderFailure({
        cause,
        ...(isAcpRequestError(cause)
          ? {
              message: isXAiPromptFailureText(cause.cause)
                ? cause.cause.message
                : cause.errorMessage,
              code: String(cause.code),
              class: cause.code === xAiRateLimitedErrorCode ? "usage_limit" : "provider_error",
            }
          : { class: "provider_error" }),
      }),
    registerExtensions: registerGrokAcpExtensions,
    extractSubagentUpdate: extractXAiAcpSubagentUpdate,
    extractSubagentEndNotice: extractXAiAcpSubagentEndNotice,
    normalizeToolCall: normalizeXAiAcpToolCallState,
    extractProposedPlanMarkdown: (toolCall) =>
      extractGrokPlanMarkdownFromToolCallData(toolCall.data, {
        platform: options.hostPlatform,
        environment: options.environment,
        homeDirectory,
      }),
    extractBackgroundTaskId: extractXAiMonitorTaskId,
    isBackgroundCommandTool: (toolCall) => xAiBackgroundShellTaskId(toolCall) !== undefined,
    extractBackgroundToolMutation: extractXAiAcpBackgroundToolMutation,
    extractBackgroundTaskCompletion: (toolCall) => [
      ...extractXAiBackgroundTaskCompletion(toolCall),
      ...extractXAiKilledBackgroundTasks(toolCall),
    ],
    isPersistentBackgroundTool: isXAiNonBlockingBackgroundTool,
    backgroundToolWakePolicy: (toolCall) =>
      isXAiMonitorTool(toolCall) ? "progress" : "completion",
    extractNativePromptId: (notification) => {
      const update = notification.update;
      if (update.sessionUpdate !== "user_message_chunk") return undefined;
      const meta = update._meta;
      const index = meta?.promptIndex;
      if (
        meta?.syntheticPrompt === true ||
        meta?.hideFromScrollback === true ||
        typeof index !== "number" ||
        !Number.isSafeInteger(index) ||
        index < 0
      )
        return undefined;
      return `prompt:${index}`;
    },
    isProviderWakeNotification: isXAiTaskCompletedWakeNotification,
    deferFinalizeForBackgroundWork: true,
    enablePostSettleContinuation: true,
    ...(options.assertComplete === undefined ? {} : { assertComplete: options.assertComplete }),
  };
}

const decodeBareTools = Schema.decodeUnknownOption(
  Schema.Struct({ _meta: Schema.Struct({ tools: Schema.Array(Schema.String) }) }),
);

export const makeGrokAdapterV2 = Effect.fn("makeGrokAdapterV2")(function* (
  options: GrokAdapterV2Options,
) {
  const context = yield* Effect.context<Effect.Services<ReturnType<typeof makeAcpAdapter>>>();
  const host = yield* ProviderHost.ProviderHost;
  const fileSystem = yield* FileSystem.FileSystem;
  const crypto = yield* Digest.Digest;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const flavor = makeGrokAcpAdapterFlavor(options, yield* HostProcess.HomeDirectory);
  const normal = yield* makeAcpAdapter({
    instanceId: options.instanceId,
    flavor,
    selfInvocation: options.selfInvocation,
    ...(options.nativeLogging === undefined ? {} : { nativeLogging: options.nativeLogging }),
    ...(options.continuationRequests === undefined
      ? {}
      : { continuationRequests: options.continuationRequests }),
    ...(options.testHooks === undefined ? {} : { testHooks: options.testHooks }),
  });
  return ProviderAdapter.ProviderAdapter.of({
    ...normal,
    bareSupport: Effect.succeed({ supported: true }),
    openSession: Effect.fn("ProviderAdapter.ProviderAdapter.openSession")((input) =>
      input.runtimePolicy.bare === undefined
        ? normal.openSession(input)
        : Effect.gen(function* () {
            const bare = input.runtimePolicy.bare!;
            if (namesT3Mcp(bare))
              return yield* new ProviderAdapter.ProviderAdapterOpenSessionError({
                driver: GROK_PROVIDER,
                providerSessionId: input.providerSessionId,
                cause:
                  "Grok bare named MCP needs search_tool/use_tool; the exact attach path is unsupported.",
              });
            const threadHash = Hex.encode(
              yield* crypto.digest(Digest.sha256, new TextEncoder().encode(input.threadId)).pipe(
                Effect.mapError(
                  (cause) =>
                    new ProviderAdapter.ProviderAdapterOpenSessionError({
                      driver: GROK_PROVIDER,
                      providerSessionId: input.providerSessionId,
                      cause,
                    }),
                ),
              ),
            );
            const home = `${bareHome(host.paths.stateDir, options.instanceId, "grok")}/thread-${threadHash}`;
            const cwd = input.runtimePolicy.cwd ?? host.paths.cwd;
            let gate = yield* Deferred.make<void, EffectAcpErrors.AcpError>();
            let metadataError: string | undefined;
            let evidence: ReadonlyArray<import("@t3tools/contracts/bareLaunch").BareEvidence> = [];
            let plannedSkills: ReadonlyArray<string> = [];
            let plannedPlugins: ReadonlyArray<string> = [];
            const fail = (reason: string) =>
              new EffectAcpErrors.AcpRequestError({ code: -32602, errorMessage: reason });
            const bareFlavor: AcpAdapterFlavor = {
              ...flavor,
              beforePrompt: Effect.suspend(() =>
                Deferred.await(gate).pipe(
                  Effect.timeoutOption("30 seconds"),
                  Effect.flatMap((ready) =>
                    Option.isNone(ready)
                      ? Effect.fail(
                          fail("Grok bare is missing before-prompt tool and command metadata."),
                        )
                      : metadataError === undefined
                        ? Effect.void
                        : Effect.fail(fail(metadataError)),
                  ),
                ),
              ),
              onAvailableCommandsUpdate: Effect.fn("GrokAdapter.onAvailableCommandsUpdate")(
                function* (commands, notification) {
                  const decoded = decodeBareTools(notification?.update);
                  const tools = Option.isSome(decoded) ? decoded.value._meta.tools : [];
                  const names = commands.map((command) => command.name);
                  const source = `Grok available_commands_update ${notification?.sessionId ?? "unknown"}; before session/prompt`;
                  evidence = [
                    bareInventoryEvidence("tools", tools, GROK_BARE_TOOLS, source),
                    bareInventoryEvidence(
                      "slash_commands",
                      names,
                      GROK_BARE_COMMANDS,
                      source,
                      true,
                    ),
                    ...evidence.filter(
                      (entry) => entry.category !== "tools" && entry.category !== "slash_commands",
                    ),
                  ];
                  const extras = [
                    ...tools.filter(
                      (name) => !GROK_BARE_TOOLS.includes(name as (typeof GROK_BARE_TOOLS)[number]),
                    ),
                    ...names.filter(
                      (name) =>
                        !GROK_BARE_COMMANDS.includes(name as (typeof GROK_BARE_COMMANDS)[number]),
                    ),
                  ];
                  const missing = [
                    ...GROK_BARE_TOOLS.filter((name) => !tools.includes(name)),
                    ...GROK_BARE_COMMANDS.filter((name) => !names.includes(name)),
                  ];
                  metadataError =
                    Option.isNone(decoded) || extras.length > 0 || missing.length > 0
                      ? `Grok bare inventory mismatch: unexpected ${extras.join(", ") || "none"}; missing ${missing.join(", ") || "none"}.`
                      : undefined;
                  yield* Deferred.succeed(gate, undefined);
                },
              ),
              makeRuntime: Effect.fn("GrokAdapter.makeRuntime")(function* (runtimeInput) {
                gate = yield* Deferred.make<void, EffectAcpErrors.AcpError>();
                metadataError = undefined;
                const prepared = yield* prepareGrokBare({
                  home,
                  cwd,
                  environment: options.environment,
                  binary: options.settings.binaryPath || "grok",
                }).pipe(
                  Effect.provideService(FileSystem.FileSystem, fileSystem),
                  Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
                  Effect.mapError((cause) =>
                    fail(cause instanceof Error ? cause.message : "Grok bare discovery failed."),
                  ),
                );
                plannedSkills = prepared.skills;
                plannedPlugins = prepared.plugins;
                evidence = [
                  {
                    category: "skills",
                    status: "observed_clean",
                    identities: prepared.observedDisabledSkills,
                    source:
                      "native grok inspect; observed disabled identities, not hook execution proof",
                  },
                ];
                if (options.makeRuntime !== undefined)
                  return yield* options.makeRuntime(runtimeInput);
                const { runtimePolicy, processEnvironment, ...nativeInput } = runtimeInput;
                return yield* makeGrokAcpRuntime({
                  ...nativeInput,
                  grokSettings: options.settings,
                  environment: {
                    ...prepared.environment,
                    ...processEnvironment,
                    T3CODE_THREAD_ID: input.threadId,
                  },
                  runtimeMode: grokLaunchRuntimeMode(runtimePolicy),
                  bare: true,
                  sessionMeta: grokBareSessionMeta(
                    grokLaunchRuntimeMode(runtimePolicy) === "full-access",
                  ),
                });
              }),
            };
            const adapter = yield* makeAcpAdapter({
              instanceId: options.instanceId,
              flavor: bareFlavor,
              selfInvocation: options.selfInvocation,
              ...(options.nativeLogging === undefined
                ? {}
                : { nativeLogging: options.nativeLogging }),
              ...(options.testHooks === undefined ? {} : { testHooks: options.testHooks }),
            }).pipe(Effect.provide(context));
            const runtime = yield* adapter.openSession(input);
            return {
              ...runtime,
              getBareReceipt: Effect.fn("GrokAdapter.getBareReceipt")(function* (
                thread: import("@t3tools/contracts/orchestrationV2").OrchestrationV2ProviderThread,
              ) {
                const sessionId = thread.nativeThreadRef?.nativeId ?? null;
                const history =
                  sessionId === null
                    ? []
                    : yield* grokBareHistoryEvidence(home, cwd, sessionId).pipe(
                        Effect.provideService(FileSystem.FileSystem, fileSystem),
                        Effect.orElseSucceed(() => []),
                      );
                return bareReceipt({
                  driver: GROK_PROVIDER,
                  bare,
                  mode: input.runtimePolicy.runtimeMode,
                  effective: `Grok ${grokLaunchRuntimeMode(input.runtimePolicy)}`,
                  controls: [
                    "own GROK_HOME and --no-leader",
                    "systemPromptOverride='.'",
                    "agentProfile.disallowedTools (14)",
                    "compat/memory/workflows/subagents off",
                    ...plannedSkills.map((name) => `skills.disabled:${name}`),
                    ...plannedPlugins.map((name) => `plugins.disabled:${name}`),
                  ],
                  retained: [
                    "system text '.'",
                    "native user-info/environment/rules block",
                    "native task wrapper",
                    "native title/helper requests",
                    `native commands: ${GROK_BARE_COMMANDS.join(", ")}`,
                    "six native tool schemas",
                  ],
                  root: `${home}/sessions`,
                  sessionId,
                  evidence: [...evidence, ...history],
                });
              }),
            };
          }),
    ),
  });
});

export type GrokAdapterV2DriverEnv =
  | Digest.Digest
  | ChildProcessSpawner.ChildProcessSpawner
  | SecureRandom.SecureRandom
  | FileSystem.FileSystem
  | IdAllocator.IdAllocatorV2
  | Path.Path
  | McpProviderSessions.McpProviderSessions
  | ProviderEventLoggers.ProviderEventLoggers
  | ProviderHost.ProviderHost;

export const GrokAdapterV2Driver: ProviderAdapterDriver<GrokSettings, GrokAdapterV2DriverEnv> = {
  create: Effect.fn("GrokAdapterV2Driver.create")(
    function* (input: ProviderAdapterDriverCreateInput<GrokSettings>) {
      const hostEnvironment = yield* HostProcess.Environment;
      const hostPlatform = yield* HostProcess.Platform;
      const selfInvocation = yield* resolveSelfInvocation();
      const providerEventLoggers = yield* ProviderEventLoggers.ProviderEventLoggers;
      const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
      const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
      return yield* makeGrokAdapterV2({
        instanceId: input.instanceId,
        settings: { ...input.config, enabled: input.enabled },
        environment: yield* mergeProviderInstanceEnvironment(input.environment, hostEnvironment),
        hostPlatform,
        selfInvocation,
        continuationRequests,
        nativeLogging: (threadId) =>
          makeNativeLogger({
            nativeEventLogger: providerEventLoggers.native,
            provider: GROK_PROVIDER,
            threadId,
          }),
      });
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapterDriverCreateError({
              driver: GROK_DRIVER_KIND,
              instanceId: input.instanceId,
              detail: "Failed to create Grok ACP adapter.",
              cause,
            }),
        ),
      ),
  ),
};
