import {
  type AuthEnvironmentScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CloudSpeechApiKey,
  CommandId,
  DEFAULT_PROMACHOS_VOICE_SETTINGS,
  IsoDateTime,
  NonNegativeInt,
  PROMACHOS_VOICE_INPUT_SAMPLE_RATE,
  PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
  PROMACHOS_VOICE_WS_PATH,
  PromachosGetVoiceCallTranscriptInput,
  PromachosStartVoiceCallInput,
  PromachosStartVoiceCallResult,
  PromachosVoiceCallEndReason,
  PromachosVoiceCallError,
  PromachosVoiceCallId,
  PromachosVoiceCallTranscript,
  PromachosVoiceClientFrame,
  type PromachosVoiceConnectionState,
  type PromachosVoiceServerFrame,
  type PromachosVoiceTranscriptEntry,
  type ServerSettings as ServerSettingsContract,
  ThreadId,
  TurnItemId,
  clampPromachosVoiceSpeed,
  isDelegatedAppThread,
  isSecretReference,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as Socket from "effect/socket/Socket";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Synchronous SHA-256 and timingSafeEqual for token binding.
import * as NodeCrypto from "node:crypto";

import type * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import { cancelledBeforeStart } from "../../orchestration-v2/RestartBackgroundNote.ts";
import * as Prism from "../../prism/PrismService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import { requireSettingsSecret } from "../../secrets/settingsSecretValue.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as TextGeneration from "../../textGeneration/TextGeneration.ts";
import {
  connectGeminiLive,
  type GeminiLiveConnection,
  type GeminiLiveConnectionError,
  type GeminiLiveEvent,
} from "./GeminiLiveClient.ts";
import {
  defaultPromachosVoiceConfig,
  PromachosVoiceConfig,
  type PromachosVoiceRuntimeConfig,
} from "./PromachosVoiceConfig.ts";
import {
  createPromachosVoiceContextmdSession,
  type PromachosVoiceContextmdCueMatch,
} from "./PromachosVoiceContextmd.ts";
import { PromachosVoiceMcpBridge } from "./PromachosVoiceMcpBridge.ts";
import { createNarrationState, formatThreadEventForNarration } from "./PromachosVoiceNarration.ts";
import {
  buildPromachosVoiceSystemInstruction,
  PROMACHOS_VOICE_TOOL_DECLARATIONS,
} from "./PromachosVoicePrompt.ts";
import * as PromachosVoiceStore from "./PromachosVoiceStore.ts";
import {
  executePromachosVoiceToolCall,
  type PromachosVoiceToolCall,
} from "./PromachosVoiceTools.ts";

const MAX_CLIENT_CONTROL_FRAME_BYTES = 16 * 1024;
const MAX_CLIENT_AUDIO_FRAME_BYTES = 256 * 1024;
const FALLBACK_CALL_TITLE = "Voice chat";

const decodeClientFrame = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PromachosVoiceClientFrame),
);
const encodeServerFrame = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const isCloudSpeechApiKey = Schema.is(CloudSpeechApiKey);

function formatIsoFromMs(ms: number): IsoDateTime {
  return IsoDateTime.make(DateTime.formatIso(DateTime.makeUnsafe(ms)));
}

function sha256Buffer(value: string): Buffer {
  return NodeCrypto.createHash("sha256").update(value, "utf8").digest();
}

function timingSafeMatches(expectedHash: Buffer, candidate: string): boolean {
  const actualHash = sha256Buffer(candidate);
  if (expectedHash.byteLength !== actualHash.byteLength) return false;
  return NodeCrypto.timingSafeEqual(expectedHash, actualHash);
}

function formatVoiceCallDuration(durationSeconds: number): string {
  const clamped = Math.max(0, Math.floor(durationSeconds));
  const minutes = Math.floor(clamped / 60);
  const seconds = clamped % 60;
  return `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}

function sanitizeShortTitle(raw: string | null | undefined): string {
  if (!raw) return FALLBACK_CALL_TITLE;
  const cleaned = raw
    .replace(/[\r\n]+/g, " ")
    .replace(/^["'`]+|["'`]+$/g, "")
    .replace(/\s+/g, " ")
    .trim();
  if (cleaned.length === 0) return FALLBACK_CALL_TITLE;
  return cleaned.length > 60 ? cleaned.slice(0, 60).trimEnd() : cleaned;
}

function safeGeminiConnectErrorMessage(code: GeminiLiveConnectionError["code"]): string {
  switch (code) {
    case "setup_timeout":
      return "Gemini Live session timed out during setup.";
    case "setup_rejected":
      return "Gemini Live rejected the session setup.";
    case "connect_failed":
      return "Could not connect to Gemini Live.";
    case "send_failed":
      return "Could not send data to Gemini Live.";
    case "closed":
      return "Gemini Live connection closed.";
  }
}

export interface PromachosVoiceAdmissionBinding {
  readonly callId: PromachosVoiceCallId;
  readonly threadId: ThreadId;
  readonly sessionId: EnvironmentAuth.AuthenticatedSession["sessionId"];
  readonly scopes: ReadonlyArray<AuthEnvironmentScope>;
  readonly proofKeyThumbprint?: string | undefined;
  readonly model: string;
  readonly voice: string;
  readonly speed: number;
  readonly language: string;
  readonly apiKey: Redacted.Redacted<string>;
  readonly kitText?: string | undefined;
}

type ActiveVoiceSlot =
  | {
      readonly status: "reserving";
      readonly callId: PromachosVoiceCallId;
      readonly threadId: ThreadId | null;
      readonly sessionId: EnvironmentAuth.AuthenticatedSession["sessionId"];
    }
  | {
      readonly status: "pending";
      readonly binding: PromachosVoiceAdmissionBinding;
      readonly tokenHash: Buffer;
      readonly expiresAtMs: number;
    }
  | {
      readonly status: "active";
      readonly binding: PromachosVoiceAdmissionBinding;
    };

export class PromachosVoiceService extends Context.Service<
  PromachosVoiceService,
  {
    readonly startVoiceCall: (
      session: EnvironmentAuth.AuthenticatedSession,
      input: PromachosStartVoiceCallInput,
    ) => Effect.Effect<PromachosStartVoiceCallResult, PromachosVoiceCallError>;
    readonly getVoiceCallTranscript: (
      session: EnvironmentAuth.AuthenticatedSession,
      input: PromachosGetVoiceCallTranscriptInput,
    ) => Effect.Effect<PromachosVoiceCallTranscript, PromachosVoiceCallError>;
    readonly consumeAdmissionToken: (input: {
      readonly token: string;
      readonly callId?: string | undefined;
      readonly threadId?: string | undefined;
    }) => Effect.Effect<PromachosVoiceAdmissionBinding | null>;
    readonly releaseSlot: (callId: PromachosVoiceCallId) => Effect.Effect<void>;
    readonly recoverPendingReceipts: (threadId?: ThreadId) => Effect.Effect<number>;
    readonly runVoiceSocket: (
      socket: Socket.Socket,
      binding: PromachosVoiceAdmissionBinding,
    ) => Effect.Effect<void>;
  }
>()("t3/promachos/voice/PromachosVoiceService") {}

const make = Effect.gen(function* () {
  const voiceConfig: PromachosVoiceRuntimeConfig = Option.getOrElse(
    yield* Effect.serviceOption(PromachosVoiceConfig),
    () => defaultPromachosVoiceConfig,
  );
  const store = yield* PromachosVoiceStore.PromachosVoiceStore;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const secretResolver = yield* SecretResolver.SecretResolver;
  const sessions = yield* SessionStore.SessionStore;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projectStore = yield* ProjectStore.ProjectStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const eventStore = yield* EventStore.EventStoreV2;
  const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const random = yield* SecureRandom.SecureRandom;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const textGenerationOpt = yield* Effect.serviceOption(TextGeneration.TextGeneration);
  const prismOpt = yield* Effect.serviceOption(Prism.PrismService);
  const adaptersOpt = yield* Effect.serviceOption(
    ProviderAdapterRegistry.ProviderAdapterRegistryV2,
  );
  const providersOpt = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const digestOpt = yield* Effect.serviceOption(Digest.Digest);
  const mcpBridgeOpt = yield* Effect.serviceOption(PromachosVoiceMcpBridge);

  const activeSlot = yield* Ref.make<ActiveVoiceSlot | null>(null);
  // Tracks every callId admitted in this process from slot reservation through final slot release
  // so concurrent recovery queries can never finalize a live call admitted while the query ran.
  const liveCallIds = new Set<PromachosVoiceCallId>();
  const receiptRecoverySemaphore = yield* Semaphore.make(1);
  const threadSendSemaphores = new Map<ThreadId, Semaphore.Semaphore>();
  const getThreadSendSemaphore = (threadId: ThreadId): Semaphore.Semaphore => {
    let sem = threadSendSemaphores.get(threadId);
    if (sem === undefined) {
      sem = Semaphore.makeUnsafe(1);
      threadSendSemaphores.set(threadId, sem);
    }
    return sem;
  };

  const activeSlotCallId = (slot: ActiveVoiceSlot | null): PromachosVoiceCallId | undefined =>
    slot === null ? undefined : slot.status === "reserving" ? slot.callId : slot.binding.callId;

  const isCallLive = (callId: PromachosVoiceCallId) =>
    Ref.get(activeSlot).pipe(
      Effect.map((slot) => liveCallIds.has(callId) || activeSlotCallId(slot) === callId),
    );

  const releaseSlotIfOwned = (callId: PromachosVoiceCallId) =>
    Ref.update(activeSlot, (current) => {
      if (current === null) return null;
      const ownerCallId = current.status === "reserving" ? current.callId : current.binding.callId;
      return ownerCallId === callId ? null : current;
    }).pipe(
      Effect.andThen(
        Effect.sync(() => {
          liveCallIds.delete(callId);
        }),
      ),
    );

  const resolveGeminiApiKey = Effect.fn("PromachosVoice.resolveGeminiApiKey")(function* () {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
          new PromachosVoiceCallError({
            code: "internal_error",
            detail: "Could not read server settings.",
          }),
      ),
    );
    const source = settings.cloudSpeechCredentials.gemini;
    if (!source) {
      return yield* new PromachosVoiceCallError({
        code: "missing_api_key",
        detail:
          "Add a Gemini API key in Settings -> Speech before starting a Promachos voice call.",
      });
    }
    if (isSecretReference(source)) {
      yield* secretResolver.invalidate([source]).pipe(Effect.ignore);
    }
    const rawKey = yield* requireSettingsSecret(secretResolver, source).pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
          new PromachosVoiceCallError({
            code: "unreadable_api_key",
            detail: "Could not resolve the configured Gemini API key.",
          }),
      ),
    );
    if (!isCloudSpeechApiKey(rawKey)) {
      return yield* new PromachosVoiceCallError({
        code: "unreadable_api_key",
        detail: "The configured Gemini API key is invalid.",
      });
    }
    return { settings, apiKey: Redacted.make(rawKey) };
  });

  const latestActiveOrCompletedRun = (threadId: ThreadId) =>
    projections.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.map((records) =>
        records.runs.findLast(
          (run) =>
            run.status !== "rolled_back" &&
            run.status !== "queued" &&
            run.status !== "cancelled" &&
            !cancelledBeforeStart(run),
        ),
      ),
      Effect.orElseSucceed(() => undefined),
    );

  const generateShortCallTitle = Effect.fn("PromachosVoice.generateShortTitle")(function* (input: {
    readonly threadId: ThreadId;
    readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
  }) {
    const nonEmpty = input.entries.filter((entry) => entry.text.trim().length > 0);
    if (nonEmpty.length === 0) return FALLBACK_CALL_TITLE;

    if (voiceConfig.titleGenerator !== undefined) {
      const custom = yield* voiceConfig.titleGenerator({ entries: nonEmpty }).pipe(
        Effect.timeoutOrElse({
          duration: voiceConfig.titleGenerationTimeout,
          orElse: () => Effect.succeed(null),
        }),
        Effect.orElseSucceed(() => null),
      );
      return sanitizeShortTitle(custom);
    }

    if (Option.isNone(textGenerationOpt)) {
      return FALLBACK_CALL_TITLE;
    }

    const settings = yield* serverSettings.getSettings.pipe(Effect.orElseSucceed(() => null));
    if (settings === null) return FALLBACK_CALL_TITLE;
    const shell = yield* orchestrator
      .getThreadShell(input.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    const project =
      shell !== null
        ? yield* projectStore.get(shell.projectId).pipe(Effect.orElseSucceed(() => Option.none()))
        : Option.none();
    if (Option.isNone(project)) return FALLBACK_CALL_TITLE;

    const transcriptExcerpt = nonEmpty
      .slice(0, 8)
      .map((entry) => `${entry.speaker === "user" ? "User" : "Promachos"}: ${entry.text.trim()}`)
      .join("\n")
      .slice(0, 1200);

    const generated = yield* textGenerationOpt.value
      .generateThreadTitle({
        cwd: project.value.workspaceRoot,
        projectId: project.value.projectId,
        message: `Summarize this short voice call into a 2-5 word title:\n${transcriptExcerpt}`,
        modelSelection: settings.textGenerationModelSelection,
      })
      .pipe(
        Effect.map((result) => result.title),
        Effect.timeoutOrElse({
          duration: voiceConfig.titleGenerationTimeout,
          orElse: () => Effect.succeed(null),
        }),
        Effect.orElseSucceed(() => null),
      );
    return sanitizeShortTitle(generated);
  });

  const ensurePromachosThreadEligible = Effect.fn("PromachosVoice.ensureThreadEligible")(function* (
    threadId: ThreadId,
    promachosHome: ServerSettingsContract["promachosHome"],
  ) {
    const thread = yield* Effect.option(projections.getThread(threadId));
    if (Option.isNone(thread) || thread.value.deletedAt !== null) {
      return yield* new PromachosVoiceCallError({
        code: "thread_not_found",
        detail: `Thread ${threadId} was not found.`,
      });
    }
    const shell = thread.value;
    if (shell.lineage.relationshipToParent === "subagent" || isDelegatedAppThread(shell)) {
      return yield* new PromachosVoiceCallError({
        code: "thread_ineligible",
        detail: "Voice calls cannot be started on subagent or delegated threads.",
      });
    }
    if (shell.bare !== undefined) {
      return yield* new PromachosVoiceCallError({
        code: "thread_ineligible",
        detail: "Voice calls cannot be started on bare threads.",
      });
    }
    const isPromachosThread =
      shell.prismRole === "promachos" ||
      (promachosHome !== null && shell.projectId === promachosHome);
    if (!isPromachosThread) {
      return yield* new PromachosVoiceCallError({
        code: "thread_ineligible",
        detail: "Voice calls are only supported in Promachos mode threads.",
      });
    }
    return shell;
  });

  const materializeDraftThread = Effect.fn("PromachosVoice.materializeDraftThread")(function* (
    draft: NonNullable<PromachosStartVoiceCallInput["materializeDraft"]>,
    settings: ServerSettingsContract,
  ) {
    const projectId = draft.projectId ?? settings.promachosHome;
    if (projectId === null) {
      return yield* new PromachosVoiceCallError({
        code: "draft_materialize_failed",
        detail: "Set a Promachos home project before starting a voice call from a draft.",
      });
    }
    const existingReceipt = yield* receipts
      .getByCommandId(draft.commandId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    if (
      Option.isSome(existingReceipt) &&
      existingReceipt.value.status === "accepted" &&
      existingReceipt.value.commandType === "thread.create"
    ) {
      const existingThreadId = existingReceipt.value.threadId;
      let existingKitText: string | undefined;
      if (Option.isSome(prismOpt)) {
        const existingThread = yield* Effect.option(projections.getThread(existingThreadId));
        if (Option.isSome(existingThread)) {
          const resolved = yield* prismOpt.value
            .resolve({
              projectId,
              role: "promachos",
              explicit: existingThread.value.modelSelection,
            })
            .pipe(Effect.orElseSucceed(() => null));
          existingKitText = resolved?.kitText || undefined;
        }
      }
      return { threadId: existingThreadId, kitText: existingKitText };
    }

    let modelSelection = draft.modelSelection ?? settings.defaultModelSelection;
    let kitText: string | undefined;
    if (Option.isSome(prismOpt) && Option.isSome(adaptersOpt) && Option.isSome(providersOpt)) {
      const adapters = adaptersOpt.value;
      const providers = providersOpt.value;
      const selected = yield* prismOpt.value
        .resolve({
          projectId,
          role: "promachos",
          inherited: draft.modelSelection,
          validate: (selection) =>
            Prism.validateLaunchSelection(selection).pipe(
              Effect.provideService(ProviderAdapterRegistry.ProviderAdapterRegistryV2, adapters),
              Effect.provideService(ProviderRegistry.ProviderRegistry, providers),
            ),
        })
        .pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
              new PromachosVoiceCallError({
                code: "draft_materialize_failed",
                detail: "No eligible Promachos model with usage headroom.",
              }),
          ),
        );
      modelSelection = selected.modelSelection;
      kitText = selected.kitText || undefined;
    } else if (modelSelection === null) {
      return yield* new PromachosVoiceCallError({
        code: "draft_materialize_failed",
        detail: "No eligible Promachos model is configured.",
      });
    }

    const threadId = ThreadId.make(yield* random.uuidV4().pipe(Effect.orDie));
    yield* orchestrator
      .dispatch({
        type: "thread.create",
        commandId: draft.commandId,
        threadId,
        projectId,
        title: draft.title ?? FALLBACK_CALL_TITLE,
        modelSelection,
        runtimeMode: draft.runtimeMode ?? settings.defaultRuntimeMode,
        interactionMode: draft.interactionMode ?? "default",
        branch: null,
        worktreePath: null,
        prismRole: "promachos",
        createdBy: "user",
        creationSource: "server",
      })
      .pipe(
        Effect.mapError(
          (cause) =>
            new PromachosVoiceCallError({
              code: "draft_materialize_failed",
              detail: cause.message,
            }),
        ),
      );
    return { threadId, kitText };
  });

  const emitReceiptAndFinalize = Effect.fn("PromachosVoice.emitReceiptAndFinalize")(
    function* (call: {
      readonly callId: PromachosVoiceCallId;
      readonly threadId: ThreadId;
      readonly title: string;
      readonly startedAt: IsoDateTime;
      readonly endedAt: IsoDateTime;
      readonly durationSeconds: number;
      readonly endReason: PromachosVoiceCallEndReason;
      readonly afterRunOrdinal: number;
      readonly entries: ReadonlyArray<PromachosVoiceTranscriptEntry>;
      readonly voice: string;
      readonly language: string;
    }): Effect.fn.Return<TurnItemId | undefined> {
      return yield* receiptRecoverySemaphore.withPermits(1)(
        Effect.gen(function* () {
          const receiptTurnItemId = TurnItemId.make(`voice-call:${call.callId}`);
          const existingRecords = yield* projections
            .getThreadRecords(call.threadId, ["turnItems"])
            .pipe(Effect.orElseSucceed(() => null));
          const alreadyInChat =
            existingRecords?.turnItems.some((item) => item.id === receiptTurnItemId) ?? false;

          let receiptDurablyWritten = alreadyInChat;
          if (!alreadyInChat) {
            const latestRun = yield* latestActiveOrCompletedRun(call.threadId);
            const startedAtUtc = DateTime.makeUnsafe(call.startedAt);
            const endedAtUtc = DateTime.makeUnsafe(call.endedAt);
            const commandId = CommandId.make(`promachos-voice:receipt:${call.callId}`);
            const receiptMessage = `${call.title} · ${formatVoiceCallDuration(call.durationSeconds)}`;

            const writeReceiptOnce = Effect.gen(function* () {
              const eventId = yield* ids.allocate.event({
                threadId: call.threadId,
                commandId,
              });
              yield* eventSink.write({
                commandId,
                events: [
                  {
                    id: eventId,
                    type: "turn-item.updated",
                    threadId: call.threadId,
                    ...(latestRun ? { runId: latestRun.id } : {}),
                    ...(latestRun?.rootNodeId ? { nodeId: latestRun.rootNodeId } : {}),
                    ...(latestRun ? { providerInstanceId: latestRun.providerInstanceId } : {}),
                    occurredAt: endedAtUtc,
                    payload: {
                      id: receiptTurnItemId,
                      threadId: call.threadId,
                      runId: latestRun?.id ?? null,
                      nodeId: latestRun?.rootNodeId ?? null,
                      providerThreadId: latestRun?.providerThreadId ?? null,
                      providerTurnId: null,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal: 0,
                      status: "completed",
                      title: call.title,
                      startedAt: startedAtUtc,
                      completedAt: endedAtUtc,
                      updatedAt: endedAtUtc,
                      type: "system_notice",
                      message: receiptMessage,
                      level: "info",
                      voiceCallReceipt: {
                        callId: call.callId,
                        title: call.title,
                        durationSeconds: NonNegativeInt.make(call.durationSeconds),
                        startedAt: call.startedAt,
                        endedAt: call.endedAt,
                        entryCount: NonNegativeInt.make(call.entries.length),
                        endReason: call.endReason,
                      },
                    },
                  },
                ],
              });
            });

            const writeResult = yield* writeReceiptOnce.pipe(
              Effect.catch(() => writeReceiptOnce),
              Effect.result,
            );
            receiptDurablyWritten = writeResult._tag === "Success";
          }

          if (!receiptDurablyWritten) {
            return undefined;
          }

          const finalized = yield* store
            .finalizeCall({
              callId: call.callId,
              title: call.title,
              endedAt: call.endedAt,
              durationSeconds: call.durationSeconds,
              endReason: call.endReason,
              afterRunOrdinal: call.afterRunOrdinal,
              receiptTurnItemId,
              entries: call.entries,
              voice: call.voice,
              language: call.language,
            })
            .pipe(Effect.orElseSucceed(() => false));
          return finalized || alreadyInChat ? receiptTurnItemId : undefined;
        }),
      );
    },
  );

  const recoverPendingReceipts: PromachosVoiceService["Service"]["recoverPendingReceipts"] =
    Effect.fn("PromachosVoiceService.recoverPendingReceipts")(function* (threadId) {
      const currentSlot = yield* Ref.get(activeSlot);
      const excludeCallId = activeSlotCallId(currentSlot);
      const pending = yield* store
        .listPendingReceipts({
          threadId,
          includeOrphanedActive: true,
          excludeCallId,
        })
        .pipe(
          Effect.orElseSucceed(
            () => [] as ReadonlyArray<PromachosVoiceStore.PromachosVoicePendingReceipt>,
          ),
        );
      let recovered = 0;
      for (const call of pending) {
        if (call.status === "active") {
          // Re-check liveness AFTER the async DB query so a call admitted while the query was
          // paused or in flight is never mistaken for a crashed orphan.
          if (yield* isCallLive(call.callId)) {
            continue;
          }
          // Orphaned active row from a prior process crash or failed markReceiptPending.
          if (!call.becameReady && call.entries.length === 0) {
            yield* store
              .finalizeCall({
                callId: call.callId,
                title: call.title.trim() || FALLBACK_CALL_TITLE,
                endedAt: call.endedAt,
                durationSeconds: call.durationSeconds,
                endReason: call.endReason,
                afterRunOrdinal: call.afterRunOrdinal,
                receiptTurnItemId: null,
                entries: call.entries,
                voice: call.voice,
                language: call.language,
              })
              .pipe(Effect.ignore);
            continue;
          }
          const recoveredTitle = call.title.trim() || FALLBACK_CALL_TITLE;
          const computedDuration =
            call.durationSeconds > 0
              ? call.durationSeconds
              : Math.max(
                  0,
                  Math.round((Date.parse(call.endedAt) - Date.parse(call.startedAt)) / 1000),
                );
          if (yield* isCallLive(call.callId)) {
            continue;
          }
          const markPendingOnce = () =>
            store.markReceiptPending({
              callId: call.callId,
              title: recoveredTitle,
              endedAt: call.endedAt,
              durationSeconds: computedDuration,
              endReason: call.endReason,
              afterRunOrdinal: call.afterRunOrdinal,
              entries: call.entries,
              voice: call.voice,
              language: call.language,
            });
          const markResult = yield* markPendingOnce().pipe(
            Effect.catch(() => markPendingOnce()),
            Effect.result,
          );
          if (markResult._tag === "Failure") {
            yield* Effect.logWarning(
              "Failed to transition orphaned active voice call to receipt_pending.",
              { callId: call.callId, threadId: call.threadId, cause: markResult.failure },
            );
            continue;
          }
          const receiptId = yield* emitReceiptAndFinalize({
            ...call,
            title: recoveredTitle,
            durationSeconds: computedDuration,
          });
          if (receiptId !== undefined) {
            recovered += 1;
          }
          continue;
        }
        const receiptId = yield* emitReceiptAndFinalize(call);
        if (receiptId !== undefined) {
          recovered += 1;
        }
      }
      return recovered;
    });

  // Register per-thread recovery with PromachosVoiceStore so the very first subsequent text turn
  // recovers any ended call left pending/active after a temporary SQLite busy window.
  yield* Effect.acquireRelease(
    store.registerPendingReceiptRecoverer((threadId) =>
      recoverPendingReceipts(threadId).pipe(Effect.orElseSucceed(() => 0)),
    ),
    () => store.registerPendingReceiptRecoverer(null),
  );

  // Recover any calls left in receipt_pending or active across a prior process crash.
  yield* recoverPendingReceipts().pipe(Effect.ignore);

  const resolveFirstTurnKitForThread = Effect.fn("PromachosVoice.resolveFirstTurnKitForThread")(
    function* (shell: {
      readonly id: ThreadId;
      readonly projectId: ServerSettingsContract["promachosHome"];
      readonly prismRole?: string | undefined;
      readonly modelSelection: Parameters<Prism.PrismService["Service"]["resolve"]>[0]["explicit"];
    }) {
      if (shell.prismRole !== "promachos" || shell.projectId === null || Option.isNone(prismOpt)) {
        return undefined;
      }
      const records = yield* projections
        .getThreadRecords(shell.id, ["runs"])
        .pipe(Effect.orElseSucceed(() => null));
      if (records !== null && records.runs.length > 0) {
        return undefined;
      }
      const resolved = yield* prismOpt.value
        .resolve({
          projectId: shell.projectId,
          role: "promachos",
          explicit: shell.modelSelection,
        })
        .pipe(Effect.orElseSucceed(() => null));
      return resolved?.kitText || undefined;
    },
  );

  const startVoiceCall: PromachosVoiceService["Service"]["startVoiceCall"] = Effect.fn(
    "PromachosVoiceService.startVoiceCall",
  )(function* (session, input) {
    if (
      !session.scopes.includes(AuthOrchestrationOperateScope) ||
      !session.scopes.includes(AuthOrchestrationReadScope)
    ) {
      return yield* new PromachosVoiceCallError({
        code: "thread_ineligible",
        detail: "Session lacks required orchestration read and operate scopes for voice calls.",
      });
    }

    if (input.threadId === undefined && input.materializeDraft === undefined) {
      return yield* new PromachosVoiceCallError({
        code: "thread_not_found",
        detail: "Either threadId or materializeDraft is required to start a voice call.",
      });
    }

    const { settings, apiKey } = yield* resolveGeminiApiKey();

    // Reserve the single active voice slot BEFORE any draft materialization side effects
    // so busy contention can never leave an orphan empty thread.
    const callId = PromachosVoiceCallId.make(`voice:${yield* random.uuidV4().pipe(Effect.orDie)}`);
    const nowMs = yield* Clock.currentTimeMillis;

    type ReserveOutcome =
      | { readonly reserved: true; readonly evictedCallId: PromachosVoiceCallId | null }
      | {
          readonly reserved: false;
          readonly activeCallId: PromachosVoiceCallId;
          readonly activeThreadId: ThreadId | null;
        };

    const reserveOutcome: ReserveOutcome = yield* Ref.modify(
      activeSlot,
      (current): readonly [ReserveOutcome, ActiveVoiceSlot | null] => {
        if (current !== null && !(current.status === "pending" && nowMs >= current.expiresAtMs)) {
          return [
            {
              reserved: false,
              activeCallId:
                current.status === "reserving" ? current.callId : current.binding.callId,
              activeThreadId:
                current.status === "reserving" ? current.threadId : current.binding.threadId,
            },
            current,
          ];
        }
        const evictedCallId = current !== null ? current.binding.callId : null;
        return [
          { reserved: true, evictedCallId },
          {
            status: "reserving",
            callId,
            threadId: input.threadId ?? null,
            sessionId: session.sessionId,
          },
        ];
      },
    );

    if (!reserveOutcome.reserved) {
      return yield* new PromachosVoiceCallError({
        code: "busy",
        detail: "A Promachos voice call is already active on this environment.",
        activeCallId: reserveOutcome.activeCallId,
        ...(reserveOutcome.activeThreadId === null
          ? {}
          : { activeThreadId: reserveOutcome.activeThreadId }),
      });
    }

    if (reserveOutcome.evictedCallId !== null) {
      liveCallIds.delete(reserveOutcome.evictedCallId);
    }
    liveCallIds.add(callId);

    return yield* Effect.gen(function* () {
      let threadId: ThreadId;
      let kitText: string | undefined;
      if (input.threadId !== undefined) {
        const shell = yield* ensurePromachosThreadEligible(input.threadId, settings.promachosHome);
        threadId = input.threadId;
        kitText = yield* resolveFirstTurnKitForThread(shell);
      } else {
        const materialized = yield* materializeDraftThread(input.materializeDraft!, settings);
        threadId = materialized.threadId;
        kitText = materialized.kitText;
        const shell = yield* ensurePromachosThreadEligible(threadId, settings.promachosHome);
        if (kitText === undefined) {
          kitText = yield* resolveFirstTurnKitForThread(shell);
        }
      }

      yield* recoverPendingReceipts(threadId).pipe(Effect.ignore);

      const voiceDefaults = settings.promachosVoice ?? DEFAULT_PROMACHOS_VOICE_SETTINGS;
      const model = input.model ?? voiceDefaults.model;
      const voice = input.voice ?? voiceDefaults.voice;
      const speed = clampPromachosVoiceSpeed(input.speed ?? voiceDefaults.speed);
      const language = input.language ?? voiceDefaults.language;

      const rawToken = NodeCrypto.randomBytes(32).toString("base64url");
      const tokenHash = sha256Buffer(rawToken);
      const tokenNowMs = yield* Clock.currentTimeMillis;
      const ttlMs = Duration.toMillis(voiceConfig.admissionTokenTtl);
      const expiresAtMs = tokenNowMs + ttlMs;
      const expiresAt = formatIsoFromMs(expiresAtMs);

      const binding: PromachosVoiceAdmissionBinding = {
        callId,
        threadId,
        sessionId: session.sessionId,
        scopes: session.scopes,
        proofKeyThumbprint: session.proofKeyThumbprint,
        model,
        voice,
        speed,
        language,
        apiKey,
        kitText,
      };

      const promoted = yield* Ref.modify(activeSlot, (current) => {
        if (current === null || current.status !== "reserving" || current.callId !== callId) {
          return [false, current] as const;
        }
        return [
          true,
          {
            status: "pending" as const,
            binding,
            tokenHash,
            expiresAtMs,
          },
        ] as const;
      });

      if (!promoted) {
        return yield* new PromachosVoiceCallError({
          code: "busy",
          detail: "A Promachos voice call is already active on this environment.",
        });
      }

      return {
        callId,
        threadId,
        wsPath: PROMACHOS_VOICE_WS_PATH,
        token: rawToken,
        expiresAt,
        model,
        voice,
        speed,
        language,
        inputSampleRate: PROMACHOS_VOICE_INPUT_SAMPLE_RATE,
        outputSampleRate: PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
      } satisfies PromachosStartVoiceCallResult;
    }).pipe(Effect.onError(() => releaseSlotIfOwned(callId)));
  });

  const getVoiceCallTranscript: PromachosVoiceService["Service"]["getVoiceCallTranscript"] =
    Effect.fn("PromachosVoiceService.getVoiceCallTranscript")(function* (session, input) {
      if (!session.scopes.includes(AuthOrchestrationReadScope)) {
        return yield* new PromachosVoiceCallError({
          code: "thread_ineligible",
          detail: "Session lacks orchestration:read scope.",
        });
      }
      const shell = yield* orchestrator.getThreadShell(input.threadId).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
            new PromachosVoiceCallError({
              code: "internal_error",
              detail: "Could not load thread metadata.",
            }),
        ),
      );
      if (shell === null || shell.deletedAt !== null) {
        return yield* new PromachosVoiceCallError({
          code: "thread_not_found",
          detail: `Thread ${input.threadId} was not found.`,
        });
      }
      yield* recoverPendingReceipts(input.threadId).pipe(Effect.ignore);
      const found = yield* store.getCall(input.threadId, input.callId).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; clients show only this detail
            new PromachosVoiceCallError({
              code: "internal_error",
              detail: "Could not read voice call transcript.",
            }),
        ),
      );
      if (Option.isNone(found)) {
        return yield* new PromachosVoiceCallError({
          code: "not_found",
          detail: `Voice call ${input.callId} was not found on thread ${input.threadId}.`,
        });
      }
      return found.value;
    });

  const consumeAdmissionToken: PromachosVoiceService["Service"]["consumeAdmissionToken"] =
    Effect.fn("PromachosVoiceService.consumeAdmissionToken")(function* (input) {
      if (!input.token || input.token.trim().length === 0) return null;
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const nowMs = yield* Clock.currentTimeMillis;
          const claimed = yield* Ref.modify(activeSlot, (current) => {
            if (current === null || current.status !== "pending") {
              return [null, current];
            }
            if (nowMs >= current.expiresAtMs) {
              return [null, null];
            }
            if (!timingSafeMatches(current.tokenHash, input.token)) {
              return [null, current];
            }
            if (input.callId !== undefined && input.callId !== current.binding.callId) {
              return [null, current];
            }
            if (input.threadId !== undefined && input.threadId !== current.binding.threadId) {
              return [null, current];
            }
            return [
              current.binding,
              {
                status: "active" as const,
                binding: current.binding,
              },
            ];
          });
          if (claimed === null) return null;

          // Fail closed on read errors, revoked/missing session, or fiber interruption during
          // admission verification so the active slot can never be stranded.
          const activeSessionsExit = yield* Effect.exit(restore(sessions.listActive()));
          if (
            Exit.isFailure(activeSessionsExit) ||
            !activeSessionsExit.value.some((entry) => entry.sessionId === claimed.sessionId)
          ) {
            yield* releaseSlotIfOwned(claimed.callId);
            if (
              Exit.isFailure(activeSessionsExit) &&
              Cause.hasInterruptsOnly(activeSessionsExit.cause)
            ) {
              return yield* Effect.interrupt;
            }
            return null;
          }
          return claimed;
        }),
      );
    });

  const runVoiceSocket: PromachosVoiceService["Service"]["runVoiceSocket"] = Effect.fn(
    "PromachosVoiceService.runVoiceSocket",
  )(function* (socket, binding) {
    yield* Effect.scoped(
      Effect.gen(function* () {
        const callScope = yield* Scope.Scope;
        const writer = yield* socket.writer;
        const reader = yield* socket.reader;

        const startedAtMs = yield* Clock.currentTimeMillis;
        const startedAt = formatIsoFromMs(startedAtMs);
        const initialEventCursor = yield* eventStore
          .latestSequence({ threadId: binding.threadId })
          .pipe(Effect.orElseSucceed(() => 0));

        const clientClosedRef = yield* Ref.make(false);

        const sendFrame = (frame: PromachosVoiceServerFrame) =>
          Ref.get(clientClosedRef).pipe(
            Effect.flatMap((closed) =>
              closed ? Effect.void : writer.write(encodeServerFrame(frame)).pipe(Effect.ignore),
            ),
          );

        const sendBinary = (bytes: Uint8Array) =>
          Ref.get(clientClosedRef).pipe(
            Effect.flatMap((closed) =>
              closed ? Effect.void : writer.write(bytes).pipe(Effect.ignore),
            ),
          );

        const closeClientTransport = (code: number, reasonText: string) =>
          Ref.modify(clientClosedRef, (closed) => (closed ? [false, true] : [true, true])).pipe(
            Effect.flatMap((shouldClose) =>
              shouldClose
                ? writer.write(new Socket.CloseEvent(code, reasonText)).pipe(Effect.ignore)
                : Effect.void,
            ),
          );

        const readThreadContextPositionOnce = () =>
          store.getThreadContextPosition(binding.threadId).pipe(
            Effect.map((position) => {
              const freshContextBoundaryOrdinal = Math.max(
                0,
                Math.floor(position.freshContextBoundaryOrdinal),
              );
              const startedOrdinal = Math.max(
                freshContextBoundaryOrdinal,
                Math.floor(position.startedOrdinal),
              );
              return {
                startedOrdinal,
                freshContextBoundaryOrdinal,
              } satisfies PromachosVoiceStore.PromachosVoiceThreadContextPosition;
            }),
          );

        const readThreadContextPosition = () =>
          readThreadContextPositionOnce().pipe(
            Effect.catch(() => readThreadContextPositionOnce()),
            Effect.result,
          );

        const initialPositionResult = yield* readThreadContextPosition();
        if (initialPositionResult._tag === "Failure") {
          yield* sendFrame({
            type: "error",
            code: "store_error",
            message: "Could not initialize voice call storage.",
            fatal: true,
          });
          yield* closeClientTransport(1011, "Voice call storage error");
          return;
        }
        const initialAfterRunOrdinal = initialPositionResult.success.startedOrdinal;
        let lastSpeechAfterRunOrdinal = initialAfterRunOrdinal;

        const createResult = yield* store
          .createCall({
            callId: binding.callId,
            threadId: binding.threadId,
            model: binding.model,
            voice: binding.voice,
            language: binding.language,
            startedAt,
            afterRunOrdinal: initialAfterRunOrdinal,
          })
          .pipe(Effect.result);

        if (createResult._tag === "Failure") {
          yield* sendFrame({
            type: "error",
            code: "store_error",
            message: "Could not initialize voice call storage.",
            fatal: true,
          });
          yield* closeClientTransport(1011, "Voice call storage error");
          return;
        }

        let currentVoice = binding.voice;
        let currentSpeed = binding.speed;
        let currentLanguage = binding.language;
        let muted = false;
        let resumptionHandle: string | null = null;
        let entrySeq = 0;
        let becameReady = false;
        let callEnding = false;
        let unexpectedResumeAttempted = false;

        const callSettings = yield* serverSettings.getSettings.pipe(
          Effect.orElseSucceed(() => null),
        );
        const callThreadOpt = yield* Effect.option(projections.getThread(binding.threadId));
        const workspaceProjectId =
          callSettings?.promachosHome ??
          (Option.isSome(callThreadOpt) ? callThreadOpt.value.projectId : null);
        const workspaceProject =
          workspaceProjectId === null
            ? Option.none()
            : yield* projectStore
                .get(workspaceProjectId)
                .pipe(Effect.orElseSucceed(() => Option.none()));
        const workspaceRoot = Option.isSome(workspaceProject)
          ? workspaceProject.value.workspaceRoot
          : null;

        const baseContextmdEffect = createPromachosVoiceContextmdSession({
          workspaceRoot,
          configPath: voiceConfig.contextmdConfigPath,
          cueTransportFactory: voiceConfig.contextmdCueTransport,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
        );
        const contextmdSession = yield* Option.isSome(digestOpt)
          ? baseContextmdEffect.pipe(Effect.provideService(Digest.Digest, digestOpt.value))
          : baseContextmdEffect;

        type SpeakerBufferPosition =
          | { readonly state: "empty" }
          | {
              readonly state: "known";
              readonly ordinal: number;
              readonly freshContextBoundary: number;
            }
          | { readonly state: "unknown" };

        const entries: PromachosVoiceTranscriptEntry[] = [];
        const speakerBuffers: Record<
          "user" | "assistant",
          { text: string; position: SpeakerBufferPosition }
        > = {
          user: { text: "", position: { state: "empty" } },
          assistant: { text: "", position: { state: "empty" } },
        };

        const finalizedRef = yield* Ref.make(false);
        const endTrigger = yield* Deferred.make<PromachosVoiceCallEndReason>();
        const activityQueue = yield* Queue.sliding<void>(1);
        const touchActivity = Queue.offer(activityQueue, undefined).pipe(Effect.asVoid);

        interface ActiveUpstream {
          readonly conn: GeminiLiveConnection;
          readonly scope: Scope.Closeable;
          readonly readerFiber: Fiber.Fiber<void, never>;
        }
        type UpstreamSlot =
          | { readonly state: "open"; readonly active: ActiveUpstream | null }
          | { readonly state: "closed" };

        const upstreamSlot = yield* Ref.make<UpstreamSlot>({ state: "open", active: null });
        const getActiveUpstream = Ref.get(upstreamSlot).pipe(
          Effect.map((slot) => (slot.state === "open" ? slot.active : null)),
        );
        const retiringConnections = new Set<GeminiLiveConnection>();
        const reconnectSemaphore = yield* Semaphore.make(1);
        const activeReconnectFibers = new Set<Fiber.Fiber<void, never>>();

        const activeToolFibers = new Map<
          string,
          { readonly toolName: string; readonly fiber: Fiber.Fiber<void, never> }
        >();
        const cancelledToolIds = new Set<string>();
        const pendingCueInjections: Array<PromachosVoiceContextmdCueMatch> = [];
        const cueFlushSemaphore = yield* Semaphore.make(1);
        let assistantSpeaking = false;
        let interactionInProgress = false;
        let reconnectingUpstream = false;
        let deferredIdleAfterTools = false;
        let currentPublishedState: PromachosVoiceConnectionState = "connecting";

        const emitState = (state: PromachosVoiceConnectionState, detail?: string) => {
          currentPublishedState = state;
          return sendFrame({
            type: "state",
            state,
            ...(detail === undefined ? {} : { detail }),
          });
        };

        const flushPendingCueInjections = cueFlushSemaphore.withPermits(1)(
          Effect.gen(function* () {
            if (
              callEnding ||
              assistantSpeaking ||
              interactionInProgress ||
              reconnectingUpstream ||
              activeToolFibers.size > 0 ||
              pendingCueInjections.length === 0
            ) {
              return;
            }
            while (pendingCueInjections.length > 0) {
              if (
                callEnding ||
                assistantSpeaking ||
                interactionInProgress ||
                reconnectingUpstream ||
                activeToolFibers.size > 0
              ) {
                return;
              }
              const upstream = yield* getActiveUpstream;
              if (upstream === null || retiringConnections.has(upstream.conn)) return;
              const next = pendingCueInjections[0]!;
              const formatted = yield* contextmdSession.formatUnservedCueItems(next.items);
              if (formatted === null) {
                pendingCueInjections.shift();
                continue;
              }
              const sent = yield* upstream.conn
                .sendClientContentTurns([{ role: "user", text: formatted.text }], {
                  turnComplete: false,
                })
                .pipe(Effect.result);
              if (sent._tag === "Failure") {
                // Keep queued and unserved so a subsequent quiet point or reconnect delivers it.
                return;
              }
              yield* contextmdSession.markEntriesServed(formatted.entries);
              pendingCueInjections.shift();
            }
          }),
        );

        const maybeEmitDeferredIdle = Effect.gen(function* () {
          if (
            activeToolFibers.size === 0 &&
            deferredIdleAfterTools &&
            !callEnding &&
            !assistantSpeaking &&
            !interactionInProgress &&
            !reconnectingUpstream
          ) {
            deferredIdleAfterTools = false;
            yield* flushPendingCueInjections;
            yield* emitState("listening");
          }
        });

        const computeCallAfterRunOrdinal = (): number => {
          let maxOrdinal = Math.max(initialAfterRunOrdinal, lastSpeechAfterRunOrdinal);
          for (const entry of entries) {
            if (
              typeof entry.freshContextOrdinal === "number" &&
              entry.freshContextOrdinal > maxOrdinal
            ) {
              maxOrdinal = entry.freshContextOrdinal;
            }
          }
          return maxOrdinal;
        };

        const checkpoint = Effect.fnUntraced(function* (
          includeRunOrdinal = false,
        ): Effect.fn.Return<boolean> {
          const writeOnce = () =>
            store.checkpointEntries({
              callId: binding.callId,
              entries,
              voice: currentVoice,
              language: currentLanguage,
              ...(includeRunOrdinal ? { afterRunOrdinal: computeCallAfterRunOrdinal() } : {}),
            });
          const result = yield* writeOnce().pipe(
            Effect.catch(() => writeOnce()),
            Effect.result,
          );
          if (result._tag === "Failure") {
            yield* Effect.logWarning("Failed to checkpoint Promachos voice transcript entries.", {
              callId: binding.callId,
              threadId: binding.threadId,
              cause: result.failure,
            });
            return false;
          }
          return true;
        });

        const flushSpeakerBuffer = Effect.fnUntraced(function* (speaker: "user" | "assistant") {
          const buffer = speakerBuffers[speaker];
          const text = buffer.text.trim();
          const bufferedPosition = buffer.position;
          buffer.text = "";
          buffer.position = { state: "empty" };
          if (text.length === 0) return;
          const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
          entrySeq += 1;
          const entryId = `${binding.callId}:e${entrySeq}`;

          if (bufferedPosition.state === "known") {
            const entryOrdinal = bufferedPosition.ordinal;
            if (entryOrdinal > lastSpeechAfterRunOrdinal) {
              lastSpeechAfterRunOrdinal = entryOrdinal;
            }
            entries.push({
              id: entryId,
              speaker,
              text,
              timestamp: nowIso,
              freshContextOrdinal: NonNegativeInt.make(entryOrdinal),
            });
            // Checkpoint utterance + current started run ordinal BEFORE acknowledging final: true
            // so any acknowledged utterance (and its post-clear boundary ordinal) survives crashes.
            // If checkpointing fails even after retry, keep the entry in memory for later flush and
            // emit a non-fatal persistence warning instead of falsely acknowledging final: true.
            const persisted = yield* checkpoint(true);
            if (persisted) {
              yield* sendFrame({
                type: "transcript",
                speaker,
                text,
                final: true,
                entryId,
                timestamp: nowIso,
              });
            } else {
              yield* sendFrame({
                type: "error",
                code: "transcript_persistence_failed",
                message:
                  "Could not persist voice transcript utterance; will retry on the next update or call end.",
                fatal: false,
              });
            }
            return;
          }

          // Position lookup failed: persist with freshContextOrdinal: null so it stays in the
          // receipt, includes when minOrdinal === 0, and fails closed across /clear (minOrdinal > 0).
          // Emit transcript_persistence_failed instead of acknowledging final: true.
          entries.push({
            id: entryId,
            speaker,
            text,
            timestamp: nowIso,
            freshContextOrdinal: null,
          });
          const persisted = yield* checkpoint(true);
          yield* sendFrame({
            type: "error",
            code: "transcript_persistence_failed",
            message: persisted
              ? "Transcript entry saved without context boundary confirmation."
              : "Transcript entry could not be persisted yet; still pending in memory.",
            fatal: false,
          });
        });

        const appendSpeakerChunk = Effect.fnUntraced(function* (
          speaker: "user" | "assistant",
          text: string,
          emitPartial: boolean,
        ) {
          if (text.length === 0) return;
          const buffer = speakerBuffers[speaker];
          const positionResult = yield* readThreadContextPosition();
          if (positionResult._tag === "Failure") {
            yield* Effect.logWarning(
              "Failed to read thread context position for Promachos voice transcript chunk.",
              {
                callId: binding.callId,
                threadId: binding.threadId,
                cause: positionResult.failure,
              },
            );
            // Never coerce a failed context-position read to 0 and never merge an unknown-position
            // chunk into a buffer whose context position is already known.
            if (buffer.text.trim().length > 0 && buffer.position.state === "known") {
              yield* flushSpeakerBuffer(speaker);
            }
            buffer.text += text;
            if (buffer.position.state === "empty" && buffer.text.trim().length > 0) {
              buffer.position = { state: "unknown" };
            }
            if (emitPartial) {
              const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
              yield* sendFrame({
                type: "transcript",
                speaker,
                text: buffer.text.trim(),
                final: false,
                timestamp: nowIso,
              });
            }
            return;
          }

          const position = positionResult.success;

          // Always split when transitioning from an unknown-position buffer to a known-position
          // chunk, OR when a manual /clear boundary advanced while known-position text was
          // buffered (never split on ordinary freshContext: false runs).
          if (
            buffer.text.trim().length > 0 &&
            (buffer.position.state === "unknown" ||
              (buffer.position.state === "known" &&
                position.freshContextBoundaryOrdinal > buffer.position.freshContextBoundary))
          ) {
            yield* flushSpeakerBuffer(speaker);
          }
          buffer.text += text;
          // Only latch ordinal & boundary once non-whitespace text enters an empty buffer so a
          // leading whitespace-only partial never pins post-clear speech to a pre-clear ordinal.
          if (buffer.position.state === "empty" && buffer.text.trim().length > 0) {
            buffer.position = {
              state: "known",
              ordinal: position.startedOrdinal,
              freshContextBoundary: position.freshContextBoundaryOrdinal,
            };
          }
          if (emitPartial) {
            const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
            yield* sendFrame({
              type: "transcript",
              speaker,
              text: buffer.text.trim(),
              final: false,
              timestamp: nowIso,
            });
          }
        });

        const closeCurrentUpstream = Effect.fnUntraced(function* () {
          // Atomically transition upstreamSlot to "closed" so no racing replacement connection
          // can install itself after teardown begins.
          const current = yield* Ref.modify(upstreamSlot, (slot) =>
            slot.state === "open"
              ? ([slot.active, { state: "closed" as const }] as const)
              : ([null, slot] as const),
          );
          if (current === null) return;
          retiringConnections.add(current.conn);
          yield* current.conn.close.pipe(Effect.ignore);
          yield* Fiber.interrupt(current.readerFiber).pipe(Effect.ignore);
          const remaining = yield* Queue.clear(current.conn.events).pipe(
            Effect.orElseSucceed(() => [] as ReadonlyArray<GeminiLiveEvent>),
          );
          for (const event of remaining) {
            if (event.type === "input_transcription" && event.text.length > 0) {
              yield* appendSpeakerChunk("user", event.text, false);
            } else if (event.type === "output_transcription" && event.text.length > 0) {
              yield* appendSpeakerChunk("assistant", event.text, false);
            }
          }
          yield* Scope.close(current.scope, Exit.void).pipe(Effect.ignore);
        });

        const runToolCall = Effect.fn("PromachosVoiceService.runToolCall")(
          function* (call: PromachosVoiceToolCall) {
            yield* sendFrame({
              type: "tool_event",
              toolName: call.name,
              status: "started",
            });
            const runToolEffect = executePromachosVoiceToolCall({
              threadId: binding.threadId,
              sessionId: binding.sessionId,
              sessionScopes: binding.scopes,
              initialKitText: binding.kitText,
              workspaceRoot,
              maxRuntimeMode: serverSettings.managedPolicy?.limits?.maxRuntimeMode,
              contextmd: contextmdSession,
              mcpBridge: Option.getOrUndefined(mcpBridgeOpt),
              shellTimeoutMs: voiceConfig.shellTimeoutMs,
              maxShellTimeoutMs: voiceConfig.maxShellTimeoutMs,
              call,
            }).pipe(
              Effect.provideService(Orchestrator.OrchestratorV2, orchestrator),
              Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
              Effect.provideService(SecureRandom.SecureRandom, random),
              Effect.provideService(FileSystem.FileSystem, fileSystem),
              Effect.provideService(Path.Path, path),
              Effect.provideService(ServerSettings.ServerSettingsService, serverSettings),
            );
            // Serialize send_message per thread so concurrent functionCalls in one batch cannot
            // both observe runs.length === 0 and duplicate the Promachos first-turn Prism kit.
            const outcome =
              call.name === "send_message"
                ? yield* getThreadSendSemaphore(binding.threadId).withPermits(1)(runToolEffect)
                : yield* runToolEffect;
            if (cancelledToolIds.has(call.id)) {
              return;
            }
            const upstream = yield* getActiveUpstream;
            if (upstream !== null) {
              yield* upstream.conn
                .sendToolResponses([
                  {
                    id: outcome.id,
                    name: outcome.name,
                    response: outcome.response,
                  },
                ])
                .pipe(Effect.ignore);
            }
            yield* sendFrame({
              type: "tool_event",
              toolName: outcome.name,
              status: outcome.status,
              summary: outcome.summary,
            });
          },
          (effect, call) =>
            effect.pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  activeToolFibers.delete(call.id);
                }).pipe(
                  Effect.flatMap(() =>
                    cancelledToolIds.has(call.id) ? Effect.void : maybeEmitDeferredIdle,
                  ),
                  Effect.ignore,
                ),
              ),
              Effect.ignore,
            ),
        );

        const handleGeminiEvent = Effect.fnUntraced(function* (
          event: GeminiLiveEvent,
          sourceConn: GeminiLiveConnection,
        ) {
          if (callEnding) return;
          switch (event.type) {
            case "audio": {
              assistantSpeaking = true;
              deferredIdleAfterTools = false;
              yield* touchActivity;
              yield* emitState("speaking");
              yield* sendBinary(event.pcm24k);
              return;
            }
            case "input_transcription": {
              yield* touchActivity;
              if (event.text.length > 0) {
                yield* appendSpeakerChunk("user", event.text, true);
              }
              if (event.finished) {
                const finalizedUserText = speakerBuffers.user.text.trim();
                yield* flushSpeakerBuffer("user");
                if (finalizedUserText.length > 0) {
                  const snapshotEntries = [...entries];
                  yield* Effect.forkIn(
                    contextmdSession
                      .scoreUserSpeech({
                        entries: snapshotEntries,
                        latestUserText: finalizedUserText,
                      })
                      .pipe(
                        Effect.flatMap((match) => {
                          if (match === null || callEnding) return Effect.void;
                          pendingCueInjections.push(match);
                          return flushPendingCueInjections;
                        }),
                        Effect.ignore,
                      ),
                    callScope,
                  );
                }
              }
              return;
            }
            case "output_transcription": {
              yield* touchActivity;
              if (event.text.length > 0) {
                if (!event.finished) {
                  assistantSpeaking = true;
                  deferredIdleAfterTools = false;
                }
                // Flush any completed user input before assistant begins speaking.
                if (speakerBuffers.user.text.trim().length > 0) {
                  yield* flushSpeakerBuffer("user");
                }
                yield* appendSpeakerChunk("assistant", event.text, true);
              }
              if (event.finished) {
                yield* flushSpeakerBuffer("assistant");
              }
              return;
            }
            case "interrupted": {
              yield* touchActivity;
              assistantSpeaking = false;
              interactionInProgress = false;
              deferredIdleAfterTools = false;
              // Flush playback immediately on barge-in without interrupting any coding agent turn!
              yield* sendFrame({ type: "playback_flush", reason: "barge_in" });
              yield* flushSpeakerBuffer("assistant");
              yield* emitState("listening");
              yield* flushPendingCueInjections;
              return;
            }
            case "turn_complete": {
              const nextInteractionInProgress = event.interactionStatus === "IN_PROGRESS";
              if (nextInteractionInProgress) {
                // Set interactionInProgress before clearing assistantSpeaking and before any yield
                // so delayed Cue fibers resolving during transcript checkpoint flushes stay buffered.
                interactionInProgress = true;
                deferredIdleAfterTools = false;
                assistantSpeaking = false;
              }
              yield* touchActivity;
              yield* flushSpeakerBuffer("user");
              yield* flushSpeakerBuffer("assistant");
              if (nextInteractionInProgress) {
                if (currentPublishedState === "listening") {
                  yield* emitState("speaking", "thinking");
                }
                return;
              }
              assistantSpeaking = false;
              interactionInProgress = false;
              if (activeToolFibers.size > 0) {
                deferredIdleAfterTools = true;
                return;
              }
              deferredIdleAfterTools = false;
              yield* flushPendingCueInjections;
              yield* emitState("listening");
              return;
            }
            case "tool_call": {
              yield* touchActivity;
              if (event.functionCalls.length > 0 && currentPublishedState === "listening") {
                yield* emitState("speaking", "thinking");
              }
              for (const call of event.functionCalls) {
                if (cancelledToolIds.has(call.id)) continue;
                const fiber = yield* Effect.forkIn(runToolCall(call), callScope);
                activeToolFibers.set(call.id, { toolName: call.name, fiber });
              }
              return;
            }
            case "tool_call_cancellation": {
              yield* touchActivity;
              for (const id of event.ids) {
                cancelledToolIds.add(id);
                const tracked = activeToolFibers.get(id);
                if (tracked) {
                  activeToolFibers.delete(id);
                  yield* Fiber.interrupt(tracked.fiber).pipe(Effect.ignore);
                  yield* sendFrame({
                    type: "tool_event",
                    toolName: tracked.toolName,
                    status: "cancelled",
                  });
                }
              }
              yield* maybeEmitDeferredIdle;
              return;
            }
            case "session_resumption_update": {
              if (event.newHandle) {
                resumptionHandle = event.newHandle;
              }
              return;
            }
            case "go_away": {
              yield* touchActivity;
              // Mark outgoing socket retiring before forking reconnect so its close never ends the call.
              retiringConnections.add(sourceConn);
              const fiber = yield* Effect.forkIn(
                reconnectUpstream({
                  nextVoice: currentVoice,
                  nextLanguage: currentLanguage,
                  reason: "go_away",
                }).pipe(Effect.asVoid, Effect.ignore),
                callScope,
              );
              activeReconnectFibers.add(fiber);
              yield* Effect.forkIn(
                Fiber.await(fiber).pipe(
                  Effect.andThen(Effect.sync(() => activeReconnectFibers.delete(fiber))),
                  Effect.ignore,
                ),
                callScope,
              );
              return;
            }
            case "closed": {
              if (retiringConnections.has(sourceConn)) return;
              const current = yield* getActiveUpstream;
              if (current?.conn !== sourceConn) return;
              const alreadyFinal = yield* Ref.get(finalizedRef);
              if (alreadyFinal) return;
              if (resumptionHandle !== null && !unexpectedResumeAttempted) {
                unexpectedResumeAttempted = true;
                retiringConnections.add(sourceConn);
                const fiber = yield* Effect.forkIn(
                  reconnectUpstream({
                    nextVoice: currentVoice,
                    nextLanguage: currentLanguage,
                    reason: "go_away",
                  }).pipe(Effect.asVoid, Effect.ignore),
                  callScope,
                );
                activeReconnectFibers.add(fiber);
                yield* Effect.forkIn(
                  Fiber.await(fiber).pipe(
                    Effect.andThen(Effect.sync(() => activeReconnectFibers.delete(fiber))),
                    Effect.ignore,
                  ),
                  callScope,
                );
                return;
              }
              yield* sendFrame({
                type: "error",
                code: "upstream_closed",
                message: "Gemini Live connection closed.",
                fatal: true,
              });
              yield* Deferred.succeed(endTrigger, "upstream_error").pipe(Effect.ignore);
              return;
            }
          }
        });

        const snapshotCallEntriesForReconnect = Effect.fnUntraced(function* () {
          const snapshot: PromachosVoiceTranscriptEntry[] = [...entries];
          const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
          const pendingUser = speakerBuffers.user.text.trim();
          if (pendingUser.length > 0) {
            snapshot.push({
              id: `${binding.callId}:pending-user`,
              speaker: "user",
              text: pendingUser,
              timestamp: nowIso,
            });
          }
          const pendingAssistant = speakerBuffers.assistant.text.trim();
          if (pendingAssistant.length > 0) {
            snapshot.push({
              id: `${binding.callId}:pending-assistant`,
              speaker: "assistant",
              text: pendingAssistant,
              timestamp: nowIso,
            });
          }
          return snapshot;
        });

        const buildInstruction = (
          language: string,
          currentCallEntries?: ReadonlyArray<PromachosVoiceTranscriptEntry>,
        ) =>
          buildPromachosVoiceSystemInstruction({
            threadId: binding.threadId,
            language,
            kitText: binding.kitText,
            currentCallEntries,
          }).pipe(
            Effect.provideService(ServerSettings.ServerSettingsService, serverSettings),
            Effect.provideService(ProjectStore.ProjectStoreV2, projectStore),
            Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
            Effect.provideService(FileSystem.FileSystem, fileSystem),
            Effect.provideService(Path.Path, path),
          );

        const openAndAttachUpstream = Effect.fnUntraced(function* (params: {
          readonly voice: string;
          readonly language: string;
          readonly handle: string | null;
          readonly carryCallEntries?: boolean;
        }): Effect.fn.Return<
          { readonly attached: boolean; readonly contextRestored: boolean },
          GeminiLiveConnectionError
        > {
          if ((yield* Ref.get(upstreamSlot)).state === "closed") {
            return { attached: false, contextRestored: false };
          }
          const snapshotFinalizedCount = entries.length;
          const snapshotPendingUser = speakerBuffers.user.text.trim();
          const snapshotPendingAssistant = speakerBuffers.assistant.text.trim();
          const currentCallEntries = params.carryCallEntries
            ? yield* snapshotCallEntriesForReconnect()
            : undefined;
          const instruction = yield* buildInstruction(params.language, currentCallEntries);
          const connScope = yield* Scope.make();
          const conn = yield* connectGeminiLive({
            endpointUrl: voiceConfig.endpointUrl,
            apiKey: binding.apiKey,
            model: binding.model,
            voice: params.voice,
            language: params.language,
            systemInstruction: instruction,
            tools: PROMACHOS_VOICE_TOOL_DECLARATIONS,
            thinkingLevel: voiceConfig.thinkingLevel,
            resumptionHandle: params.handle,
            setupTimeout: voiceConfig.setupTimeout,
          }).pipe(
            Scope.provide(connScope),
            Effect.onError(() => Scope.close(connScope, Exit.void).pipe(Effect.ignore)),
          );

          type InstallOutcome =
            | { readonly installed: false; readonly prev: null }
            | { readonly installed: true; readonly prev: ActiveUpstream | null };

          let contextRestored = true;
          if (params.carryCallEntries) {
            // Detach outgoing conn0 BEFORE installing conn1 so no further speech arrives on conn0
            // and no client audio overtakes intervening context replay on conn1.
            type DetachOutcome =
              | { readonly closed: true; readonly prev: null }
              | { readonly closed: false; readonly prev: ActiveUpstream | null };
            const detached = yield* Ref.modify(
              upstreamSlot,
              (slot): readonly [DetachOutcome, UpstreamSlot] => {
                if (slot.state === "closed") {
                  return [{ closed: true, prev: null }, slot];
                }
                return [
                  { closed: false, prev: slot.active },
                  { state: "open", active: null },
                ];
              },
            );
            if (detached.closed) {
              retiringConnections.add(conn);
              yield* conn.close.pipe(Effect.ignore);
              yield* Scope.close(connScope, Exit.void).pipe(Effect.ignore);
              return { attached: false, contextRestored: false };
            }
            if (detached.prev !== null) {
              retiringConnections.add(detached.prev.conn);
              yield* detached.prev.conn.close.pipe(Effect.ignore);
              yield* Fiber.interrupt(detached.prev.readerFiber).pipe(Effect.ignore);
              const remainingEvents = yield* Queue.clear(detached.prev.conn.events).pipe(
                Effect.orElseSucceed(() => [] as ReadonlyArray<GeminiLiveEvent>),
              );
              for (const ev of remainingEvents) {
                if (ev.type === "input_transcription" && ev.text.length > 0) {
                  yield* appendSpeakerChunk("user", ev.text, false);
                } else if (ev.type === "output_transcription" && ev.text.length > 0) {
                  yield* appendSpeakerChunk("assistant", ev.text, false);
                }
              }
              yield* Scope.close(detached.prev.scope, Exit.void).pipe(Effect.ignore);
            }
            yield* flushSpeakerBuffer("user");
            yield* flushSpeakerBuffer("assistant");

            let skippedSnapshotUser = false;
            let skippedSnapshotAssistant = false;
            const intervening = entries.slice(snapshotFinalizedCount).filter((entry) => {
              if (
                !skippedSnapshotUser &&
                entry.speaker === "user" &&
                snapshotPendingUser.length > 0 &&
                entry.text === snapshotPendingUser
              ) {
                skippedSnapshotUser = true;
                return false;
              }
              if (
                !skippedSnapshotAssistant &&
                entry.speaker === "assistant" &&
                snapshotPendingAssistant.length > 0 &&
                entry.text === snapshotPendingAssistant
              ) {
                skippedSnapshotAssistant = true;
                return false;
              }
              return true;
            });

            if (intervening.length > 0) {
              const forwardResult = yield* conn
                .sendClientContentTurns(
                  intervening.map((entry) => ({
                    role: entry.speaker === "user" ? ("user" as const) : ("model" as const),
                    text: entry.text,
                  })),
                  { turnComplete: false },
                )
                .pipe(Effect.result);
              if (forwardResult._tag === "Failure") {
                contextRestored = false;
                yield* Effect.logWarning(
                  "Failed to forward intervening speech turns to replacement Gemini Live session.",
                  {
                    callId: binding.callId,
                    threadId: binding.threadId,
                    cause: forwardResult.failure,
                  },
                );
              }
            }
          }

          const readerFiber = yield* Effect.forever(
            Queue.take(conn.events).pipe(Effect.flatMap((event) => handleGeminiEvent(event, conn))),
          ).pipe(Effect.ignore, Effect.forkIn(callScope));

          const nextActive: ActiveUpstream = {
            conn,
            scope: connScope,
            readerFiber,
          };

          // Atomically install only while upstreamSlot is still open; if teardown closed the
          // slot while this handshake or drain was in flight, immediately close the replacement.
          const installOutcome = yield* Ref.modify(
            upstreamSlot,
            (slot): readonly [InstallOutcome, UpstreamSlot] => {
              if (slot.state === "closed") {
                return [{ installed: false, prev: null }, slot];
              }
              return [
                { installed: true, prev: slot.active },
                { state: "open", active: nextActive },
              ];
            },
          );

          if (!installOutcome.installed) {
            retiringConnections.add(conn);
            yield* Fiber.interrupt(readerFiber).pipe(Effect.ignore);
            yield* conn.close.pipe(Effect.ignore);
            yield* Scope.close(connScope, Exit.void).pipe(Effect.ignore);
            return { attached: false, contextRestored: false };
          }

          unexpectedResumeAttempted = false;
          if (installOutcome.prev !== null) {
            retiringConnections.add(installOutcome.prev.conn);
            yield* Fiber.interrupt(installOutcome.prev.readerFiber).pipe(Effect.ignore);
            yield* installOutcome.prev.conn.close.pipe(Effect.ignore);
            yield* Scope.close(installOutcome.prev.scope, Exit.void).pipe(Effect.ignore);
          }
          return { attached: true, contextRestored };
        });

        const reconnectUpstream = Effect.fnUntraced(function* (params: {
          readonly nextVoice: string;
          readonly nextLanguage: string;
          readonly reason: "go_away" | "settings_update";
        }): Effect.fn.Return<boolean> {
          return yield* reconnectSemaphore.withPermits(1)(
            Effect.gen(function* () {
              if (
                (yield* Ref.get(finalizedRef)) ||
                (yield* Ref.get(upstreamSlot)).state === "closed"
              ) {
                return false;
              }
              const handleForReconnect = resumptionHandle;
              const withoutHandle = handleForReconnect === null;
              reconnectingUpstream = true;
              assistantSpeaking = false;
              interactionInProgress = false;
              deferredIdleAfterTools = false;
              yield* emitState(
                "reconnecting",
                params.reason === "go_away"
                  ? withoutHandle
                    ? "Reconnecting Gemini Live session without resumption handle"
                    : "Refreshing Gemini Live session"
                  : "Applying voice settings",
              );
              yield* sendFrame({ type: "playback_flush", reason: "reconnecting" });

              const attempt = yield* openAndAttachUpstream({
                voice: params.nextVoice,
                language: params.nextLanguage,
                handle: handleForReconnect,
                carryCallEntries: withoutHandle,
              }).pipe(
                Effect.result,
                Effect.ensuring(
                  Effect.sync(() => {
                    reconnectingUpstream = false;
                  }),
                ),
              );

              if (attempt._tag === "Success") {
                if (!attempt.success.attached) return false;
                currentVoice = params.nextVoice;
                currentLanguage = params.nextLanguage;
                yield* emitState(
                  "listening",
                  withoutHandle
                    ? attempt.success.contextRestored
                      ? "Reconnected without session handle; restored spoken transcript context."
                      : "Reconnected without session handle; some recent speech could not be replayed."
                    : undefined,
                );
                yield* flushPendingCueInjections;
                return true;
              }

              if (params.reason === "settings_update") {
                // Resumption rejected the mid-call voice/language update; keep the call alive on prior settings.
                const current = yield* getActiveUpstream;
                if (current === null && resumptionHandle !== null) {
                  yield* openAndAttachUpstream({
                    voice: currentVoice,
                    language: currentLanguage,
                    handle: resumptionHandle,
                  }).pipe(Effect.ignore);
                }
                yield* emitState("listening");
                yield* flushPendingCueInjections;
                return false;
              }

              if (
                (yield* Ref.get(finalizedRef)) ||
                (yield* Ref.get(upstreamSlot)).state === "closed"
              ) {
                return false;
              }
              yield* sendFrame({
                type: "error",
                code: "reconnect_failed",
                message: "Could not resume Gemini Live session after GoAway.",
                fatal: true,
              });
              yield* Deferred.succeed(endTrigger, "upstream_error").pipe(Effect.ignore);
              return false;
            }),
          );
        });

        // Idempotent finalizer: runs AT MOST ONCE regardless of how many exit paths race.
        const finalizeOnce = Effect.fn("PromachosVoiceService.finalizeOnce")(function* (
          reason: PromachosVoiceCallEndReason,
        ) {
          const won = yield* Ref.modify(finalizedRef, (done) =>
            done ? [false, true] : [true, true],
          );
          if (!won) return;
          callEnding = true;

          // Close upstream slot atomically FIRST so no in-flight reconnect can install a new
          // socket after teardown starts, and interrupt any active tool/reconnect fibers.
          yield* closeCurrentUpstream();
          for (const fiber of activeReconnectFibers) {
            yield* Fiber.interrupt(fiber).pipe(Effect.ignore);
          }
          activeReconnectFibers.clear();
          for (const tracked of activeToolFibers.values()) {
            yield* Fiber.interrupt(tracked.fiber).pipe(Effect.ignore);
          }
          activeToolFibers.clear();

          yield* flushSpeakerBuffer("user");
          yield* flushSpeakerBuffer("assistant");

          yield* sendFrame({ type: "playback_flush", reason: "ended" });

          // Close revoked or shutting-down client transports immediately before title generation.
          if (reason === "session_revoked" || reason === "server_shutdown") {
            yield* sendFrame({ type: "state", state: "ended" });
            yield* closeClientTransport(
              reason === "session_revoked" ? 1008 : 1000,
              reason === "session_revoked" ? "Session revoked" : "Server shutdown",
            );
          }

          const endedAtMs = yield* Clock.currentTimeMillis;
          const endedAt = formatIsoFromMs(endedAtMs);
          const durationSeconds = Math.max(0, Math.round((endedAtMs - startedAtMs) / 1000));
          const afterRunOrdinal = computeCallAfterRunOrdinal();

          // Do not generate a title or emit a 0s chat receipt when the call never became ready
          // and captured zero transcript entries.
          if (!becameReady && entries.length === 0) {
            yield* store
              .finalizeCall({
                callId: binding.callId,
                title: FALLBACK_CALL_TITLE,
                endedAt,
                durationSeconds,
                endReason: reason,
                afterRunOrdinal,
                receiptTurnItemId: null,
                entries,
                voice: currentVoice,
                language: currentLanguage,
              })
              .pipe(Effect.ignore);

            yield* sendFrame({ type: "state", state: "ended" });
            yield* sendFrame({
              type: "ended",
              callId: binding.callId,
              title: FALLBACK_CALL_TITLE,
              durationSeconds: NonNegativeInt.make(durationSeconds),
              endReason: reason,
            });
            yield* closeClientTransport(1000, "Voice call ended");
            yield* releaseSlotIfOwned(binding.callId);
            return;
          }

          const title = yield* generateShortCallTitle({
            threadId: binding.threadId,
            entries,
          });

          // Persist ended transcript as receipt_pending BEFORE writing the chat receipt event so
          // a failed event write or restart preserves the transcript for production recovery.
          const markPendingOnce = () =>
            store.markReceiptPending({
              callId: binding.callId,
              title,
              endedAt,
              durationSeconds,
              endReason: reason,
              afterRunOrdinal,
              entries,
              voice: currentVoice,
              language: currentLanguage,
            });
          const pendingPersistResult = yield* markPendingOnce().pipe(
            Effect.catch(() => markPendingOnce()),
            Effect.result,
          );

          if (pendingPersistResult._tag === "Failure") {
            yield* Effect.logWarning("Failed to persist Promachos voice receipt_pending state.", {
              callId: binding.callId,
              threadId: binding.threadId,
              cause: pendingPersistResult.failure,
            });
          }

          const durableReceiptTurnItemId =
            pendingPersistResult._tag === "Failure"
              ? undefined
              : yield* emitReceiptAndFinalize({
                  callId: binding.callId,
                  threadId: binding.threadId,
                  title,
                  startedAt,
                  endedAt,
                  durationSeconds,
                  endReason: reason,
                  afterRunOrdinal,
                  entries,
                  voice: currentVoice,
                  language: currentLanguage,
                });

          yield* sendFrame({ type: "state", state: "ended" });
          yield* sendFrame({
            type: "ended",
            callId: binding.callId,
            title,
            durationSeconds: NonNegativeInt.make(durationSeconds),
            endReason: reason,
            ...(durableReceiptTurnItemId === undefined
              ? {}
              : { receiptTurnItemId: durableReceiptTurnItemId }),
          });
          yield* closeClientTransport(1000, "Voice call ended");
          yield* releaseSlotIfOwned(binding.callId);
        });

        // Guarantee cleanup even on unexpected interruption / server shutdown.
        yield* Scope.addFinalizer(callScope, finalizeOnce("server_shutdown").pipe(Effect.ignore));

        // 1. Start live session revocation watcher BEFORE upstream setup so revocation races the
        // entire socket lifetime; fail closed if the watcher itself errors.
        const revocationFiber = yield* sessions
          .awaitInvalidation(binding.sessionId, binding.proofKeyThumbprint)
          .pipe(
            Effect.matchEffect({
              onFailure: () => Deferred.succeed(endTrigger, "session_revoked").pipe(Effect.ignore),
              onSuccess: () => Deferred.succeed(endTrigger, "session_revoked").pipe(Effect.ignore),
            }),
            Effect.forkIn(callScope),
          );

        // 2. Connect upstream Gemini Live (racing revocation/endTrigger) before signaling ready.
        yield* emitState("connecting");
        const initialOutcome = yield* Effect.raceFirst(
          openAndAttachUpstream({
            voice: currentVoice,
            language: currentLanguage,
            handle: null,
          }).pipe(
            Effect.result,
            Effect.map((result) => ({ _tag: "connect" as const, result })),
          ),
          Deferred.await(endTrigger).pipe(
            Effect.map((reason) => ({ _tag: "ended" as const, reason })),
          ),
        );

        if (initialOutcome._tag === "ended") {
          yield* Fiber.interrupt(revocationFiber).pipe(Effect.ignore);
          yield* finalizeOnce(initialOutcome.reason);
          return;
        }

        if (initialOutcome.result._tag === "Failure") {
          yield* Fiber.interrupt(revocationFiber).pipe(Effect.ignore);
          yield* sendFrame({
            type: "error",
            code: initialOutcome.result.failure.code,
            message: safeGeminiConnectErrorMessage(initialOutcome.result.failure.code),
            fatal: true,
          });
          yield* finalizeOnce("upstream_error");
          return;
        }

        becameReady = true;
        yield* store.markCallReady(binding.callId).pipe(Effect.ignore);
        yield* sendFrame({
          type: "ready",
          callId: binding.callId,
          threadId: binding.threadId,
          model: binding.model,
          voice: currentVoice,
          speed: currentSpeed,
          language: currentLanguage,
          inputSampleRate: PROMACHOS_VOICE_INPUT_SAMPLE_RATE,
          outputSampleRate: PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
          startedAt,
        });
        yield* emitState("listening");

        // 3. Cursor-tracked thread event narration fiber.
        const initialTurnItems = yield* projections
          .getThreadRecords(binding.threadId, ["turnItems"])
          .pipe(
            Effect.map((records) => records.turnItems),
            Effect.orElseSucceed(() => undefined),
          );
        const narrationState = createNarrationState(initialEventCursor, initialTurnItems);
        const narrationFiber = yield* eventSink
          .stream({ threadId: binding.threadId, afterSequence: initialEventCursor })
          .pipe(
            Stream.runForEach((stored) =>
              Effect.gen(function* () {
                const text = formatThreadEventForNarration(stored, narrationState);
                if (text === null) return;
                yield* touchActivity;
                const upstream = yield* getActiveUpstream;
                if (upstream !== null) {
                  yield* upstream.conn.sendClientText(text).pipe(Effect.ignore);
                }
              }),
            ),
            Effect.ignore,
            Effect.forkIn(callScope),
          );

        // 4. Client WS reader fiber (binary 16 kHz PCM16 + JSON control frames).
        const clientReaderFiber = yield* Effect.gen(function* () {
          let exitedOnHangup = false;
          yield* Effect.gen(function* () {
            while (true) {
              const frames = yield* reader.pull;
              if (callEnding) return;
              for (const frame of frames) {
                if (callEnding) return;
                if (typeof frame === "string") {
                  if (Buffer.byteLength(frame, "utf8") > MAX_CLIENT_CONTROL_FRAME_BYTES) {
                    yield* sendFrame({
                      type: "error",
                      code: "invalid_frame",
                      message: "Control frame exceeds maximum size.",
                      fatal: false,
                    });
                    continue;
                  }
                  const decoded = yield* decodeClientFrame(frame).pipe(Effect.result);
                  if (decoded._tag === "Failure") {
                    yield* sendFrame({
                      type: "error",
                      code: "invalid_frame",
                      message: "Invalid voice control frame.",
                      fatal: false,
                    });
                    continue;
                  }
                  yield* touchActivity;
                  const cmd = decoded.success;
                  switch (cmd.type) {
                    case "hangup": {
                      exitedOnHangup = true;
                      yield* Deferred.succeed(endTrigger, "hangup").pipe(Effect.ignore);
                      return;
                    }
                    case "mute": {
                      muted = cmd.muted;
                      break;
                    }
                    case "ping": {
                      yield* sendFrame({
                        type: "pong",
                        ...(cmd.ts === undefined ? {} : { ts: cmd.ts }),
                      });
                      break;
                    }
                    case "update_settings": {
                      const nextSpeed =
                        cmd.speed === undefined
                          ? currentSpeed
                          : clampPromachosVoiceSpeed(cmd.speed);
                      const nextVoice = cmd.voice ?? currentVoice;
                      const nextLanguage = cmd.language ?? currentLanguage;
                      currentSpeed = nextSpeed;
                      const needsUpstreamReconnect =
                        nextVoice !== currentVoice || nextLanguage !== currentLanguage;
                      if (!needsUpstreamReconnect) {
                        yield* sendFrame({
                          type: "settings_applied",
                          voice: currentVoice,
                          speed: currentSpeed,
                          language: currentLanguage,
                          appliedImmediately: true,
                        });
                      } else if (resumptionHandle === null) {
                        // Never open a fresh unresumed session mid-call (would drop spoken context).
                        yield* sendFrame({
                          type: "settings_applied",
                          voice: currentVoice,
                          speed: currentSpeed,
                          language: currentLanguage,
                          appliedImmediately: false,
                          note: "Voice or language change will apply on the next call.",
                        });
                      } else {
                        const applied = yield* reconnectUpstream({
                          nextVoice,
                          nextLanguage,
                          reason: "settings_update",
                        });
                        yield* sendFrame({
                          type: "settings_applied",
                          voice: currentVoice,
                          speed: currentSpeed,
                          language: currentLanguage,
                          appliedImmediately: applied,
                          ...(applied
                            ? {}
                            : { note: "Voice or language change will apply on the next call." }),
                        });
                      }
                      break;
                    }
                  }
                } else {
                  if (frame.byteLength === 0 || frame.byteLength > MAX_CLIENT_AUDIO_FRAME_BYTES) {
                    continue;
                  }
                  yield* touchActivity;
                  if (muted) continue;
                  const upstream = yield* getActiveUpstream;
                  if (upstream !== null) {
                    yield* upstream.conn.sendAudioPcm16(frame).pipe(Effect.ignore);
                  }
                }
              }
            }
          }).pipe(Effect.ignore);

          // Only treat as an unexpected client disconnect if we did NOT exit via hangup.
          if (exitedOnHangup || callEnding) return;
          yield* Ref.set(clientClosedRef, true);
          const done = yield* Ref.get(finalizedRef);
          if (done) return;
          yield* Effect.sleep(voiceConfig.disconnectGrace).pipe(
            Effect.andThen(Deferred.succeed(endTrigger, "disconnect_timeout").pipe(Effect.ignore)),
            Effect.forkIn(callScope),
          );
        }).pipe(Effect.ignore, Effect.forkIn(callScope));

        // 5. Idle timeout watcher fiber.
        const idleFiber = yield* Effect.gen(function* () {
          while (true) {
            const heard = yield* Queue.take(activityQueue).pipe(
              Effect.timeoutOption(voiceConfig.idleTimeout),
            );
            if (Option.isNone(heard)) {
              yield* Deferred.succeed(endTrigger, "idle_timeout").pipe(Effect.ignore);
              return;
            }
          }
        }).pipe(Effect.ignore, Effect.forkIn(callScope));

        // 6. Hard max-duration cap fiber.
        const maxDurationFiber = yield* Effect.sleep(voiceConfig.maxDuration).pipe(
          Effect.andThen(Deferred.succeed(endTrigger, "max_duration").pipe(Effect.ignore)),
          Effect.ignore,
          Effect.forkIn(callScope),
        );

        const endReason = yield* Deferred.await(endTrigger);

        yield* Fiber.interrupt(narrationFiber).pipe(Effect.ignore);
        yield* Fiber.interrupt(clientReaderFiber).pipe(Effect.ignore);
        yield* Fiber.interrupt(idleFiber).pipe(Effect.ignore);
        yield* Fiber.interrupt(maxDurationFiber).pipe(Effect.ignore);
        yield* Fiber.interrupt(revocationFiber).pipe(Effect.ignore);

        yield* finalizeOnce(endReason);
      }).pipe(Effect.ignore),
    ).pipe(Effect.ensuring(releaseSlotIfOwned(binding.callId)));
  });

  return PromachosVoiceService.of({
    startVoiceCall,
    getVoiceCallTranscript,
    consumeAdmissionToken,
    releaseSlot: releaseSlotIfOwned,
    recoverPendingReceipts,
    runVoiceSocket,
  });
});

export const layer = Layer.effect(PromachosVoiceService, make);
