import {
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
import * as SecureRandom from "effect/crypto/SecureRandom";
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
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Synchronous SHA-256 and timingSafeEqual for token binding.
import * as NodeCrypto from "node:crypto";

import type * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import { requireSettingsSecret } from "../../secrets/settingsSecretValue.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as TextGeneration from "../../textGeneration/TextGeneration.ts";
import {
  connectGeminiLive,
  type GeminiLiveConnection,
  type GeminiLiveEvent,
} from "./GeminiLiveClient.ts";
import {
  defaultPromachosVoiceConfig,
  PromachosVoiceConfig,
  type PromachosVoiceRuntimeConfig,
} from "./PromachosVoiceConfig.ts";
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

export interface PromachosVoiceAdmissionBinding {
  readonly callId: PromachosVoiceCallId;
  readonly threadId: ThreadId;
  readonly sessionId: EnvironmentAuth.AuthenticatedSession["sessionId"];
  readonly proofKeyThumbprint?: string | undefined;
  readonly model: string;
  readonly voice: string;
  readonly speed: number;
  readonly language: string;
  readonly apiKey: Redacted.Redacted<string>;
}

type ActiveVoiceSlot =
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

  const activeSlot = yield* Ref.make<ActiveVoiceSlot | null>(null);

  const releaseSlotIfOwned = (callId: PromachosVoiceCallId) =>
    Ref.update(activeSlot, (current) =>
      current !== null && current.binding.callId === callId ? null : current,
    );

  const resolveGeminiApiKey = Effect.fn("PromachosVoice.resolveGeminiApiKey")(function* () {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.mapError(
        () =>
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

  const maxRunOrdinalForThread = (threadId: ThreadId) =>
    projections.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.map((records) =>
        records.runs.reduce(
          (max, run) => (run.status !== "rolled_back" && run.ordinal > max ? run.ordinal : max),
          0,
        ),
      ),
      Effect.orElseSucceed(() => 0),
    );

  const latestActiveOrCompletedRun = (threadId: ThreadId) =>
    projections.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.map((records) =>
        records.runs.findLast((run) => run.status !== "rolled_back" && run.status !== "cancelled"),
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
      return existingReceipt.value.threadId;
    }

    const threadId = ThreadId.make(yield* random.uuidV4().pipe(Effect.orDie));
    const modelSelection =
      draft.modelSelection ??
      settings.defaultModelSelection ??
      settings.textGenerationModelSelection;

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
    return threadId;
  });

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

    const { settings, apiKey } = yield* resolveGeminiApiKey();

    let threadId: ThreadId;
    if (input.threadId !== undefined) {
      yield* ensurePromachosThreadEligible(input.threadId, settings.promachosHome);
      threadId = input.threadId;
    } else if (input.materializeDraft !== undefined) {
      threadId = yield* materializeDraftThread(input.materializeDraft, settings);
      yield* ensurePromachosThreadEligible(threadId, settings.promachosHome);
    } else {
      return yield* new PromachosVoiceCallError({
        code: "thread_not_found",
        detail: "Either threadId or materializeDraft is required to start a voice call.",
      });
    }

    const voiceDefaults = settings.promachosVoice ?? DEFAULT_PROMACHOS_VOICE_SETTINGS;
    const model = input.model ?? voiceDefaults.model;
    const voice = input.voice ?? voiceDefaults.voice;
    const speed = clampPromachosVoiceSpeed(input.speed ?? voiceDefaults.speed);
    const language = input.language ?? voiceDefaults.language;

    const callId = PromachosVoiceCallId.make(`voice:${yield* random.uuidV4().pipe(Effect.orDie)}`);
    const rawToken = NodeCrypto.randomBytes(32).toString("base64url");
    const tokenHash = sha256Buffer(rawToken);
    const nowMs = yield* Clock.currentTimeMillis;
    const ttlMs = Duration.toMillis(voiceConfig.admissionTokenTtl);
    const expiresAtMs = nowMs + ttlMs;
    const expiresAt = formatIsoFromMs(expiresAtMs);

    const binding: PromachosVoiceAdmissionBinding = {
      callId,
      threadId,
      sessionId: session.sessionId,
      proofKeyThumbprint: session.proofKeyThumbprint,
      model,
      voice,
      speed,
      language,
      apiKey,
    };

    type ClaimOutcome =
      | { readonly claimed: true }
      | {
          readonly claimed: false;
          readonly activeCallId: PromachosVoiceCallId;
          readonly activeThreadId: ThreadId;
        };

    const claimOutcome: ClaimOutcome = yield* Ref.modify(
      activeSlot,
      (current): readonly [ClaimOutcome, ActiveVoiceSlot | null] => {
        if (current !== null && !(current.status === "pending" && nowMs >= current.expiresAtMs)) {
          return [
            {
              claimed: false,
              activeCallId: current.binding.callId,
              activeThreadId: current.binding.threadId,
            },
            current,
          ];
        }
        return [
          { claimed: true },
          {
            status: "pending",
            binding,
            tokenHash,
            expiresAtMs,
          },
        ];
      },
    );

    if (!claimOutcome.claimed) {
      return yield* new PromachosVoiceCallError({
        code: "busy",
        detail: "A Promachos voice call is already active on this environment.",
        activeCallId: claimOutcome.activeCallId,
        activeThreadId: claimOutcome.activeThreadId,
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
      const found = yield* store.getCall(input.threadId, input.callId).pipe(
        Effect.mapError(
          () =>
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

      // Reject if the bound auth session was revoked before WS upgrade.
      const activeSessions = yield* sessions.listActive().pipe(Effect.orElseSucceed(() => null));
      if (
        activeSessions !== null &&
        !activeSessions.some((entry) => entry.sessionId === claimed.sessionId)
      ) {
        yield* releaseSlotIfOwned(claimed.callId);
        return null;
      }
      return claimed;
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
        const initialAfterRunOrdinal = yield* maxRunOrdinalForThread(binding.threadId);
        const initialEventCursor = yield* eventStore
          .latestSequence({ threadId: binding.threadId })
          .pipe(Effect.orElseSucceed(() => 0));

        yield* store
          .createCall({
            callId: binding.callId,
            threadId: binding.threadId,
            model: binding.model,
            voice: binding.voice,
            language: binding.language,
            startedAt,
            afterRunOrdinal: initialAfterRunOrdinal,
          })
          .pipe(Effect.ignore);

        let currentVoice = binding.voice;
        let currentSpeed = binding.speed;
        let currentLanguage = binding.language;
        let muted = false;
        let resumptionHandle: string | null = null;
        let entrySeq = 0;

        const entries: PromachosVoiceTranscriptEntry[] = [];
        let pendingUserText = "";
        let pendingAssistantText = "";

        const finalizedRef = yield* Ref.make(false);
        const clientClosedRef = yield* Ref.make(false);
        const endTrigger = yield* Deferred.make<PromachosVoiceCallEndReason>();
        const activityQueue = yield* Queue.sliding<void>(1);
        const touchActivity = Queue.offer(activityQueue, undefined).pipe(Effect.asVoid);

        const upstreamRef = yield* Ref.make<{
          readonly conn: GeminiLiveConnection;
          readonly scope: Scope.Closeable;
          readonly readerFiber: Fiber.Fiber<void, never>;
        } | null>(null);
        const reconnectSemaphore = yield* Semaphore.make(1);

        const activeToolFibers = new Map<
          string,
          { readonly toolName: string; readonly fiber: Fiber.Fiber<void, never> }
        >();
        const cancelledToolIds = new Set<string>();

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

        const checkpoint = Effect.fnUntraced(function* () {
          yield* store
            .checkpointEntries({
              callId: binding.callId,
              entries,
              voice: currentVoice,
              language: currentLanguage,
            })
            .pipe(Effect.ignore);
        });

        const flushSpeakerBuffer = Effect.fnUntraced(function* (speaker: "user" | "assistant") {
          const text = (speaker === "user" ? pendingUserText : pendingAssistantText).trim();
          if (speaker === "user") pendingUserText = "";
          else pendingAssistantText = "";
          if (text.length === 0) return;
          const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
          entrySeq += 1;
          const entryId = `${binding.callId}:e${entrySeq}`;
          entries.push({
            id: entryId,
            speaker,
            text,
            timestamp: nowIso,
          });
          yield* sendFrame({
            type: "transcript",
            speaker,
            text,
            final: true,
            entryId,
            timestamp: nowIso,
          });
          yield* checkpoint();
        });

        const closeCurrentUpstream = Effect.fnUntraced(function* () {
          const current = yield* Ref.getAndSet(upstreamRef, null);
          if (current === null) return;
          yield* Fiber.interrupt(current.readerFiber).pipe(Effect.ignore);
          yield* current.conn.close.pipe(Effect.ignore);
          yield* Scope.close(current.scope, Exit.void).pipe(Effect.ignore);
        });

        const runToolCall = Effect.fn("PromachosVoiceService.runToolCall")(
          function* (call: PromachosVoiceToolCall) {
            yield* sendFrame({
              type: "tool_event",
              toolName: call.name,
              status: "started",
            });
            const outcome = yield* executePromachosVoiceToolCall({
              threadId: binding.threadId,
              call,
            }).pipe(
              Effect.provideService(Orchestrator.OrchestratorV2, orchestrator),
              Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
              Effect.provideService(SecureRandom.SecureRandom, random),
            );
            if (cancelledToolIds.has(call.id)) {
              return;
            }
            const upstream = yield* Ref.get(upstreamRef);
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
                }),
              ),
              Effect.ignore,
            ),
        );

        const handleGeminiEvent = Effect.fnUntraced(function* (
          event: GeminiLiveEvent,
          sourceConn: GeminiLiveConnection,
        ) {
          switch (event.type) {
            case "audio": {
              yield* touchActivity;
              yield* sendFrame({ type: "state", state: "speaking" });
              yield* sendBinary(event.pcm24k);
              return;
            }
            case "input_transcription": {
              yield* touchActivity;
              if (event.text.length > 0) {
                pendingUserText += event.text;
                const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
                yield* sendFrame({
                  type: "transcript",
                  speaker: "user",
                  text: pendingUserText.trim(),
                  final: false,
                  timestamp: nowIso,
                });
              }
              if (event.finished) {
                yield* flushSpeakerBuffer("user");
              }
              return;
            }
            case "output_transcription": {
              yield* touchActivity;
              if (event.text.length > 0) {
                // Flush any completed user input before assistant begins speaking.
                if (pendingUserText.trim().length > 0) {
                  yield* flushSpeakerBuffer("user");
                }
                pendingAssistantText += event.text;
                const nowIso = formatIsoFromMs(yield* Clock.currentTimeMillis);
                yield* sendFrame({
                  type: "transcript",
                  speaker: "assistant",
                  text: pendingAssistantText.trim(),
                  final: false,
                  timestamp: nowIso,
                });
              }
              if (event.finished) {
                yield* flushSpeakerBuffer("assistant");
              }
              return;
            }
            case "interrupted": {
              yield* touchActivity;
              // Flush playback immediately on barge-in without interrupting any coding agent turn!
              yield* sendFrame({ type: "playback_flush", reason: "barge_in" });
              yield* flushSpeakerBuffer("assistant");
              yield* sendFrame({ type: "state", state: "listening" });
              return;
            }
            case "turn_complete": {
              yield* touchActivity;
              yield* flushSpeakerBuffer("user");
              yield* flushSpeakerBuffer("assistant");
              yield* sendFrame({ type: "state", state: "listening" });
              return;
            }
            case "tool_call": {
              yield* touchActivity;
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
              // Transparently reconnect upstream using the saved resumption handle without dropping client WS.
              yield* Effect.forkIn(
                reconnectUpstream({
                  nextVoice: currentVoice,
                  nextLanguage: currentLanguage,
                  reason: "go_away",
                }).pipe(Effect.ignore),
                callScope,
              );
              return;
            }
            case "closed": {
              const current = yield* Ref.get(upstreamRef);
              if (current?.conn !== sourceConn) return;
              // If we have a resumption handle and the call has not ended, try transparent resume once.
              const alreadyFinal = yield* Ref.get(finalizedRef);
              if (!alreadyFinal) {
                yield* sendFrame({
                  type: "error",
                  code: "upstream_closed",
                  message: event.reason || "Gemini Live connection closed.",
                  fatal: true,
                });
                yield* Deferred.succeed(endTrigger, "upstream_error").pipe(Effect.ignore);
              }
              return;
            }
          }
        });

        const buildInstruction = () =>
          buildPromachosVoiceSystemInstruction({
            threadId: binding.threadId,
            language: currentLanguage,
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
        }) {
          const instruction = yield* buildInstruction();
          const connScope = yield* Scope.make();
          const conn = yield* connectGeminiLive({
            endpointUrl: voiceConfig.endpointUrl,
            apiKey: binding.apiKey,
            model: binding.model,
            voice: params.voice,
            language: params.language,
            systemInstruction: instruction,
            tools: PROMACHOS_VOICE_TOOL_DECLARATIONS,
            resumptionHandle: params.handle,
            setupTimeout: voiceConfig.setupTimeout,
          }).pipe(
            Scope.provide(connScope),
            Effect.onError(() => Scope.close(connScope, Exit.void).pipe(Effect.ignore)),
          );

          const readerFiber = yield* Effect.forever(
            Queue.take(conn.events).pipe(Effect.flatMap((event) => handleGeminiEvent(event, conn))),
          ).pipe(Effect.ignore, Effect.forkIn(callScope));

          const prev = yield* Ref.getAndSet(upstreamRef, {
            conn,
            scope: connScope,
            readerFiber,
          });
          if (prev !== null) {
            yield* Fiber.interrupt(prev.readerFiber).pipe(Effect.ignore);
            yield* prev.conn.close.pipe(Effect.ignore);
            yield* Scope.close(prev.scope, Exit.void).pipe(Effect.ignore);
          }
        });

        const reconnectUpstream = Effect.fnUntraced(function* (params: {
          readonly nextVoice: string;
          readonly nextLanguage: string;
          readonly reason: "go_away" | "settings_update";
        }): Effect.fn.Return<boolean> {
          return yield* reconnectSemaphore.withPermits(1)(
            Effect.gen(function* () {
              const alreadyFinal = yield* Ref.get(finalizedRef);
              if (alreadyFinal) return false;
              yield* sendFrame({
                type: "state",
                state: "reconnecting",
                detail:
                  params.reason === "go_away"
                    ? "Refreshing Gemini Live session"
                    : "Applying voice settings",
              });
              yield* sendFrame({ type: "playback_flush", reason: "reconnecting" });

              const attempt = yield* openAndAttachUpstream({
                voice: params.nextVoice,
                language: params.nextLanguage,
                handle: resumptionHandle,
              }).pipe(Effect.result);

              if (attempt._tag === "Success") {
                currentVoice = params.nextVoice;
                currentLanguage = params.nextLanguage;
                yield* sendFrame({ type: "state", state: "listening" });
                return true;
              }

              if (params.reason === "settings_update") {
                // Resumption rejected the mid-call voice/language update; keep the call alive on prior settings.
                const current = yield* Ref.get(upstreamRef);
                if (current === null) {
                  yield* openAndAttachUpstream({
                    voice: currentVoice,
                    language: currentLanguage,
                    handle: resumptionHandle,
                  }).pipe(Effect.ignore);
                }
                yield* sendFrame({ type: "state", state: "listening" });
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

          // Interrupt any in-flight tool fibers.
          for (const tracked of activeToolFibers.values()) {
            yield* Fiber.interrupt(tracked.fiber).pipe(Effect.ignore);
          }
          activeToolFibers.clear();

          yield* flushSpeakerBuffer("user");
          yield* flushSpeakerBuffer("assistant");
          yield* closeCurrentUpstream();

          const endedAtMs = yield* Clock.currentTimeMillis;
          const endedAt = formatIsoFromMs(endedAtMs);
          const durationSeconds = Math.max(0, Math.round((endedAtMs - startedAtMs) / 1000));
          const title = yield* generateShortCallTitle({
            threadId: binding.threadId,
            entries,
          });
          const afterRunOrdinal = yield* maxRunOrdinalForThread(binding.threadId);
          const latestRun = yield* latestActiveOrCompletedRun(binding.threadId);
          const receiptTurnItemId = TurnItemId.make(`voice-call:${binding.callId}`);

          const dbWon = yield* store
            .finalizeCall({
              callId: binding.callId,
              title,
              endedAt,
              durationSeconds,
              endReason: reason,
              afterRunOrdinal,
              receiptTurnItemId,
              entries,
              voice: currentVoice,
              language: currentLanguage,
            })
            .pipe(Effect.orElseSucceed(() => false));

          if (dbWon) {
            const nowUtc = DateTime.makeUnsafe(endedAtMs);
            const commandId = CommandId.make(`promachos-voice:receipt:${binding.callId}`);
            const receiptMessage = `${title} · ${formatVoiceCallDuration(durationSeconds)}`;
            const eventId = yield* ids.allocate
              .event({ threadId: binding.threadId, commandId })
              .pipe(Effect.orDie);

            yield* eventSink
              .write({
                commandId,
                events: [
                  {
                    id: eventId,
                    type: "turn-item.updated",
                    threadId: binding.threadId,
                    ...(latestRun ? { runId: latestRun.id } : {}),
                    ...(latestRun?.rootNodeId ? { nodeId: latestRun.rootNodeId } : {}),
                    ...(latestRun ? { providerInstanceId: latestRun.providerInstanceId } : {}),
                    occurredAt: nowUtc,
                    payload: {
                      id: receiptTurnItemId,
                      threadId: binding.threadId,
                      runId: latestRun?.id ?? null,
                      nodeId: latestRun?.rootNodeId ?? null,
                      providerThreadId: latestRun?.providerThreadId ?? null,
                      providerTurnId: null,
                      nativeItemRef: null,
                      parentItemId: null,
                      ordinal: 0,
                      status: "completed",
                      title,
                      startedAt: DateTime.makeUnsafe(startedAtMs),
                      completedAt: nowUtc,
                      updatedAt: nowUtc,
                      type: "system_notice",
                      message: receiptMessage,
                      level: "info",
                      voiceCallReceipt: {
                        callId: binding.callId,
                        title,
                        durationSeconds: NonNegativeInt.make(durationSeconds),
                        startedAt,
                        endedAt,
                        entryCount: NonNegativeInt.make(entries.length),
                        endReason: reason,
                      },
                    },
                  },
                ],
              })
              .pipe(Effect.ignore);
          }

          yield* sendFrame({ type: "playback_flush", reason: "ended" });
          yield* sendFrame({ type: "state", state: "ended" });
          yield* sendFrame({
            type: "ended",
            callId: binding.callId,
            title,
            durationSeconds: NonNegativeInt.make(durationSeconds),
            endReason: reason,
            receiptTurnItemId,
          });
          yield* writer.write(new Socket.CloseEvent(1000, "Voice call ended")).pipe(Effect.ignore);
          yield* releaseSlotIfOwned(binding.callId);
        });

        // Guarantee cleanup even on unexpected interruption / server shutdown.
        yield* Scope.addFinalizer(callScope, finalizeOnce("server_shutdown").pipe(Effect.ignore));

        // 1. Connect upstream Gemini Live before signaling ready.
        yield* sendFrame({ type: "state", state: "connecting" });
        const initialConnect = yield* openAndAttachUpstream({
          voice: currentVoice,
          language: currentLanguage,
          handle: null,
        }).pipe(Effect.result);

        if (initialConnect._tag === "Failure") {
          yield* sendFrame({
            type: "error",
            code: initialConnect.failure.code,
            message: initialConnect.failure.message,
            fatal: true,
          });
          yield* finalizeOnce("upstream_error");
          return;
        }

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
        yield* sendFrame({ type: "state", state: "listening" });

        // 2. Cursor-tracked thread event narration fiber.
        const narrationState = createNarrationState(initialEventCursor);
        const narrationFiber = yield* eventSink
          .stream({ threadId: binding.threadId, afterSequence: initialEventCursor })
          .pipe(
            Stream.runForEach((stored) =>
              Effect.gen(function* () {
                const text = formatThreadEventForNarration(stored, narrationState);
                if (text === null) return;
                yield* touchActivity;
                const upstream = yield* Ref.get(upstreamRef);
                if (upstream !== null) {
                  yield* upstream.conn.sendClientText(text).pipe(Effect.ignore);
                }
              }),
            ),
            Effect.ignore,
            Effect.forkIn(callScope),
          );

        // 3. Client WS reader fiber (binary 16 kHz PCM16 + JSON control frames).
        const clientReaderFiber = yield* Effect.gen(function* () {
          let exitedOnHangup = false;
          yield* Effect.gen(function* () {
            while (true) {
              const frames = yield* reader.pull;
              for (const frame of frames) {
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
                  const upstream = yield* Ref.get(upstreamRef);
                  if (upstream !== null) {
                    yield* upstream.conn.sendAudioPcm16(frame).pipe(Effect.ignore);
                  }
                }
              }
            }
          }).pipe(Effect.ignore);

          // Only treat as an unexpected client disconnect if we did NOT exit via hangup.
          if (exitedOnHangup) return;
          yield* Ref.set(clientClosedRef, true);
          const done = yield* Ref.get(finalizedRef);
          if (done) return;
          yield* Effect.sleep(voiceConfig.disconnectGrace).pipe(
            Effect.andThen(Deferred.succeed(endTrigger, "disconnect_timeout").pipe(Effect.ignore)),
            Effect.forkIn(callScope),
          );
        }).pipe(Effect.ignore, Effect.forkIn(callScope));

        // 4. Idle timeout watcher fiber.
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

        // 5. Hard max-duration cap fiber.
        const maxDurationFiber = yield* Effect.sleep(voiceConfig.maxDuration).pipe(
          Effect.andThen(Deferred.succeed(endTrigger, "max_duration").pipe(Effect.ignore)),
          Effect.ignore,
          Effect.forkIn(callScope),
        );

        // 6. Live session revocation watcher fiber (races active call).
        const revocationFiber = yield* sessions
          .awaitInvalidation(binding.sessionId, binding.proofKeyThumbprint)
          .pipe(
            Effect.andThen(Deferred.succeed(endTrigger, "session_revoked").pipe(Effect.ignore)),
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
    );
  });

  return PromachosVoiceService.of({
    startVoiceCall,
    getVoiceCallTranscript,
    consumeAdmissionToken,
    releaseSlot: releaseSlotIfOwned,
    runVoiceSocket,
  });
});

export const layer = Layer.effect(PromachosVoiceService, make);
