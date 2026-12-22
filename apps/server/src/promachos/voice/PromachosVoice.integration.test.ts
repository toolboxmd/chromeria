// oxlint-disable effecttsgo/node-builtin-import -- the test runs a raw Node HTTP server as the voice endpoint.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { assert, describe, it, vi } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthStandardClientScopes,
} from "@t3tools/contracts/auth";
import {
  CommandId,
  EnvironmentId,
  EventId,
  IsoDateTime,
  MessageId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemJson,
} from "@t3tools/contracts/orchestrationV2";
import {
  DEFAULT_PROMACHOS_VOICE_LANGUAGE,
  DEFAULT_PROMACHOS_VOICE_MODEL,
  DEFAULT_PROMACHOS_VOICE_NAME,
  DEFAULT_PROMACHOS_VOICE_SETTINGS,
  DEFAULT_PROMACHOS_VOICE_SPEED,
  MAX_PROMACHOS_VOICE_SPEED,
  MIN_PROMACHOS_VOICE_SPEED,
  PROMACHOS_VOICE_INPUT_SAMPLE_RATE,
  PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE,
  PROMACHOS_VOICE_PRESET_VOICES,
  PROMACHOS_VOICE_WS_PATH,
  PromachosVoiceCallId,
  clampPromachosVoiceSpeed,
} from "@t3tools/contracts/promachosVoice";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ServerSettings } from "@t3tools/contracts/settings";
import { CloudSpeechProvider } from "@t3tools/contracts/speech";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Socket from "effect/socket/Socket";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";

import type * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as SessionStore from "../../auth/SessionStore.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ResourceWebSocketServer from "../../http/ResourceWebSocketServer.ts";
import { guardHttpResponseWriteErrors } from "../../httpResponseErrorGuard.ts";
import * as CommandReceiptStore from "../../orchestration-v2/CommandReceiptStore.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as EventStore from "../../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import { CodexProviderCapabilities } from "../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as ProviderReplayHarness from "../../../testkit/ProviderReplayHarness.ts";
import * as OrchestrationCommandReceipts from "../../persistence/OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "../../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../../persistence/Sqlite.ts";
import * as ManagedPolicy from "../../policy/ManagedPolicy.ts";
import * as Prism from "../../prism/PrismService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as SecretResolver from "../../secrets/SecretResolver.ts";
import * as ServerSettingsModule from "../../serverSettings.ts";
import { buildGeminiLiveSetupPayload } from "./GeminiLiveClient.ts";
import * as VoiceContext from "./PromachosVoiceContextmd.ts";
import * as PromachosVoiceConfig from "./PromachosVoiceConfig.ts";
import {
  makeThreadNarrator,
  createNarrationState,
  formatThreadEventForNarration,
} from "./PromachosVoiceNarration.ts";
import { promachosVoiceRouteLayer } from "./PromachosVoiceRoute.ts";
import * as PromachosVoiceService from "./PromachosVoiceService.ts";
import * as PromachosVoiceStore from "./PromachosVoiceStore.ts";

const TEST_GEMINI_API_KEY = "AIzaSyFakeUltraSecretKey1234567890";

interface AsyncInbox<A> {
  readonly push: (value: A) => void;
  readonly take: Effect.Effect<A>;
}

function createAsyncInbox<A>(): AsyncInbox<A> {
  const buffered: A[] = [];
  const waiters: Array<(value: A) => void> = [];
  return {
    push: (value) => {
      const waiter = waiters.shift();
      if (waiter !== undefined) {
        waiter(value);
      } else {
        buffered.push(value);
      }
    },
    take: Effect.promise(
      () =>
        new Promise<A>((resolve) => {
          if (buffered.length > 0) {
            resolve(buffered.shift()!);
          } else {
            waiters.push(resolve);
          }
        }),
    ),
  };
}

interface AsyncGate {
  readonly promise: Promise<void>;
  readonly release: () => void;
}

function createAsyncGate(): AsyncGate {
  let release!: () => void;
  const promise = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { promise, release };
}

interface FakeGeminiConnectionRecord {
  readonly url: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly socket: NodeWS.WebSocket;
  readonly setupDeferred: Deferred.Deferred<Record<string, unknown>>;
  readonly messages: AsyncInbox<Record<string, unknown>>;
  readonly closed: Deferred.Deferred<{ readonly code: number; readonly reason: string }>;
  readonly sendJson: (payload: Record<string, unknown>) => Effect.Effect<void>;
  readonly close: (code?: number, reason?: string) => Effect.Effect<void>;
}

const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeUnknownJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const isCloudSpeechProvider = Schema.is(CloudSpeechProvider);
const decodeServerSettingsEffect = Schema.decodeEffect(ServerSettings);
const decodeTurnItemJsonEffect = Schema.decodeUnknownEffect(OrchestrationV2TurnItemJson);
const encodeTurnItemEffect = Schema.encodeEffect(OrchestrationV2TurnItem);

const startFakeGeminiLiveServer = (options?: {
  readonly rejectSetupOnConnection?: (
    connectionIndex: number,
    setup: Record<string, unknown>,
  ) => { readonly code: number; readonly reason: string } | null;
  readonly holdSetupCompleteOnConnection?: (connectionIndex: number) => AsyncGate | null;
}) =>
  Effect.gen(function* () {
    const connections = yield* Queue.unbounded<FakeGeminiConnectionRecord>();
    let connectionCount = 0;

    const wss = yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<NodeWS.WebSocketServer>((resolve) => {
            const server = new NodeWS.WebSocketServer({
              host: "127.0.0.1",
              port: 0,
              perMessageDeflate: false,
            });
            server.once("listening", () => resolve(server));
          }),
      ),
      (server) =>
        Effect.promise(
          () =>
            new Promise<void>((resolve) => {
              for (const client of server.clients) client.terminate();
              server.close(() => resolve());
            }),
        ),
    );

    wss.on("connection", (socket, req) => {
      const index = connectionCount++;
      const setupDeferred = Deferred.makeUnsafe<Record<string, unknown>>();
      const messages = createAsyncInbox<Record<string, unknown>>();
      const closed = Deferred.makeUnsafe<{ readonly code: number; readonly reason: string }>();
      let sawSetup = false;

      socket.on("message", (raw) => {
        const text =
          typeof raw === "string"
            ? raw
            : Buffer.isBuffer(raw)
              ? raw.toString("utf8")
              : Array.isArray(raw)
                ? Buffer.concat(raw).toString("utf8")
                : Buffer.from(raw).toString("utf8");
        const parsed = decodeUnknownJson(text) as Record<string, unknown>;
        if (!sawSetup && "setup" in parsed) {
          sawSetup = true;
          Deferred.doneUnsafe(setupDeferred, Exit.succeed(parsed));
          // Enforce Google's documented Gemini Live handshake contracts per model family:
          // - gemini-4-live rejects thinkingBudget
          // - standard gemini-3.8-live rejects thinkingConfig
          // - extended thinking gemini-3.8 rejects thinkingLevel: "MINIMAL"
          const setupObj = parsed.setup as Record<string, unknown> | undefined;
          const modelStr = String(setupObj?.model ?? "");
          const genCfg = setupObj?.generationConfig as Record<string, unknown> | undefined;
          const thinkingCfg = genCfg?.thinkingConfig as Record<string, unknown> | undefined;
          if (
            modelStr === `models/${DEFAULT_PROMACHOS_VOICE_MODEL}` &&
            thinkingCfg !== undefined &&
            "thinkingBudget" in thinkingCfg
          ) {
            socket.close(1007, "thinkingBudget is unsupported on gemini-4-live");
            return;
          }
          if (modelStr.startsWith("models/gemini-3.8") && thinkingCfg !== undefined) {
            const isExtended = modelStr.includes("thinking") || modelStr.includes("pro");
            if (!isExtended) {
              socket.close(1007, "thinkingConfig is unsupported on standard gemini-3.8 live");
              return;
            }
            if (thinkingCfg.thinkingLevel === "MINIMAL") {
              socket.close(1007, "thinkingLevel MINIMAL is unsupported on gemini-3.8 extended");
              return;
            }
          }
          const reject = options?.rejectSetupOnConnection?.(index, parsed) ?? null;
          if (reject !== null) {
            socket.close(reject.code, reject.reason);
            return;
          }
          const hold = options?.holdSetupCompleteOnConnection?.(index) ?? null;
          if (hold !== null) {
            void hold.promise.then(() => {
              if (socket.readyState === NodeWS.WebSocket.OPEN) {
                socket.send(encodeUnknownJson({ setupComplete: {} }));
              }
            });
            return;
          }
          socket.send(encodeUnknownJson({ setupComplete: {} }));
          return;
        }
        messages.push(parsed);
      });

      socket.on("close", (code, reasonBuffer) => {
        Deferred.doneUnsafe(closed, Exit.succeed({ code, reason: reasonBuffer.toString("utf8") }));
      });

      const record: FakeGeminiConnectionRecord = {
        url: req.url ?? "",
        headers: req.headers,
        socket,
        setupDeferred,
        messages,
        closed,
        sendJson: (payload) =>
          Effect.sync(() => {
            if (socket.readyState === NodeWS.WebSocket.OPEN) {
              socket.send(encodeUnknownJson(payload));
            }
          }),
        close: (code = 1000, reason = "") =>
          Effect.sync(() => {
            if (
              socket.readyState === NodeWS.WebSocket.OPEN ||
              socket.readyState === NodeWS.WebSocket.CONNECTING
            ) {
              socket.close(code, reason);
            }
          }),
      };
      Queue.offerUnsafe(connections, record);
    });

    const address = wss.address();
    if (address === null || typeof address === "string") {
      throw new Error("Expected TCP address for fake Gemini Live server");
    }
    const endpointUrl = `ws://127.0.0.1:${address.port}/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent`;

    return {
      endpointUrl,
      nextConnection: Queue.take(connections),
      connectionCount: () => connectionCount,
    };
  });

interface ClientWsHandle {
  readonly socket: NodeWS.WebSocket;
  readonly upgradeHeaders: NodeHttp.IncomingHttpHeaders;
  readonly jsonFrames: Queue.Queue<Record<string, unknown>>;
  readonly binaryFrames: Queue.Queue<Uint8Array>;
  readonly closed: Deferred.Deferred<{ readonly code: number; readonly reason: string }>;
  readonly sendJson: (payload: Record<string, unknown>) => Effect.Effect<void>;
  readonly sendBinary: (bytes: Uint8Array) => Effect.Effect<void>;
  readonly close: () => Effect.Effect<void>;
}

const connectClientVoiceWs = (url: string) =>
  Effect.acquireRelease(
    Effect.gen(function* () {
      const jsonFrames = yield* Queue.unbounded<Record<string, unknown>>();
      const binaryFrames = yield* Queue.unbounded<Uint8Array>();
      return yield* Effect.promise(
        () =>
          new Promise<ClientWsHandle>((resolve, reject) => {
            const closed = Deferred.makeUnsafe<{
              readonly code: number;
              readonly reason: string;
            }>();
            let upgradeHeaders: NodeHttp.IncomingHttpHeaders = {};

            const socket = new NodeWS.WebSocket(url, { perMessageDeflate: true });
            socket.on("upgrade", (response) => {
              upgradeHeaders = response.headers;
            });
            socket.on("message", (data, isBinary) => {
              if (isBinary) {
                const bytes = Buffer.isBuffer(data)
                  ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
                  : Array.isArray(data)
                    ? new Uint8Array(Buffer.concat(data))
                    : new Uint8Array(data as ArrayBuffer);
                Queue.offerUnsafe(binaryFrames, bytes);
              } else {
                const text = Buffer.isBuffer(data) ? data.toString("utf8") : String(data);
                Queue.offerUnsafe(jsonFrames, decodeUnknownJson(text) as Record<string, unknown>);
              }
            });
            socket.on("close", (code, reasonBuffer) => {
              Deferred.doneUnsafe(
                closed,
                Exit.succeed({ code, reason: reasonBuffer.toString("utf8") }),
              );
            });
            socket.once("open", () => {
              resolve({
                socket,
                upgradeHeaders,
                jsonFrames,
                binaryFrames,
                closed,
                sendJson: (payload) =>
                  Effect.sync(() => {
                    socket.send(encodeUnknownJson(payload));
                  }),
                sendBinary: (bytes) =>
                  Effect.sync(() => {
                    socket.send(bytes, { binary: true });
                  }),
                close: () =>
                  Effect.sync(() => {
                    if (
                      socket.readyState === NodeWS.WebSocket.OPEN ||
                      socket.readyState === NodeWS.WebSocket.CONNECTING
                    ) {
                      socket.close(1000);
                    }
                  }),
              });
            });
            socket.once("error", reject);
          }),
      );
    }),
    (handle) => handle.close(),
  );

const expectWsUpgradeRejected = (url: string) =>
  Effect.promise(
    () =>
      new Promise<number>((resolve, reject) => {
        const socket = new NodeWS.WebSocket(url);
        socket.once("unexpected-response", (_req, res) => {
          res.resume();
          resolve(res.statusCode ?? 0);
        });
        socket.once("open", () => {
          socket.close();
          reject(new Error(`Expected WebSocket upgrade rejection for ${url}, but it opened`));
        });
        socket.once("error", () => {
          // Ignore trailing error after unexpected-response.
        });
      }),
  );

const takeMatchingFrame = (
  queue: Queue.Dequeue<Record<string, unknown>>,
  predicate: (frame: Record<string, unknown>) => boolean,
) =>
  Effect.gen(function* () {
    while (true) {
      const frame = yield* Queue.take(queue);
      if (predicate(frame)) return frame;
    }
  });

const takeMatchingInboxMessage = (
  inbox: AsyncInbox<Record<string, unknown>>,
  predicate: (frame: Record<string, unknown>) => boolean,
) =>
  Effect.gen(function* () {
    while (true) {
      const frame = yield* inbox.take;
      if (predicate(frame)) return frame;
    }
  });

const makeHarness = Effect.fn("PromachosVoiceTest.makeHarness")(function* (options?: {
  readonly configOverrides?: Partial<PromachosVoiceConfig.PromachosVoiceRuntimeConfig>;
  readonly rejectSetupOnConnection?: (
    connectionIndex: number,
    setup: Record<string, unknown>,
  ) => { readonly code: number; readonly reason: string } | null;
  readonly holdSetupCompleteOnConnection?: (connectionIndex: number) => AsyncGate | null;
  readonly seedGeminiKey?: string | null;
  readonly seedPromachosHomeAgentsMd?: string | null;
  readonly setPromachosHome?: boolean;
  readonly wrapSessionStore?: (
    store: SessionStore.SessionStore["Service"],
  ) => SessionStore.SessionStore["Service"];
  readonly wrapEventSink?: (
    sink: EventSink.EventSinkV2["Service"],
  ) => EventSink.EventSinkV2["Service"];
  readonly wrapVoiceStore?: (
    store: PromachosVoiceStore.PromachosVoiceStore["Service"],
  ) => PromachosVoiceStore.PromachosVoiceStore["Service"];
  readonly prismService?: Prism.PrismService["Service"];
  readonly providerRegistry?: ProviderRegistry.ProviderRegistry["Service"];
  readonly databasePath?: string;
  readonly seedProjects?: boolean;
}) {
  const scope = yield* Scope.Scope;
  const fakeGemini = yield* startFakeGeminiLiveServer({
    ...(options?.rejectSetupOnConnection
      ? { rejectSetupOnConnection: options.rejectSetupOnConnection }
      : {}),
    ...(options?.holdSetupCompleteOnConnection
      ? { holdSetupCompleteOnConnection: options.holdSetupCompleteOnConnection }
      : {}),
  });

  const capturedLogs: string[] = [];
  const captureLogger = Logger.make(({ message, cause }) => {
    capturedLogs.push(`${String(message)} ${String(cause ?? "")}`);
  });

  const baseDir = yield* Effect.flatMap(FileSystem.FileSystem, (fs) =>
    fs.makeTempDirectoryScoped({ prefix: "t3-promachos-voice-test-" }),
  );
  const pathService = yield* Path.Path;
  const fsService = yield* FileSystem.FileSystem;

  const homeDir = pathService.join(baseDir, "promachos-home");
  yield* fsService.makeDirectory(homeDir, { recursive: true });
  if (options?.seedPromachosHomeAgentsMd !== null) {
    yield* fsService.writeFileString(
      pathService.join(homeDir, "AGENTS.md"),
      options?.seedPromachosHomeAgentsMd ??
        "# Promachos Persona\nI am the Promachos, concise and direct.",
    );
  }
  const otherProjectDir = pathService.join(baseDir, "other-code-project");
  yield* fsService.makeDirectory(otherProjectDir, { recursive: true });

  const layerConfig = ServerConfig.layerTest(baseDir, { prefix: "t3-voice-cfg-" });
  const layerDb =
    options?.databasePath !== undefined
      ? SqlitePersistence.layerFromPath(options.databasePath).pipe(
          Layer.provide(NodeServices.layer),
        )
      : SqlitePersistence.layerMemory;
  const layerEnvId = Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(EnvironmentId.make("voice-test-env")),
  });
  const layerSecrets = ServerSecretStore.layer.pipe(
    Layer.provide(layerConfig),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(NodeServices.layer),
  );
  const layerSettings = ServerSettingsModule.layer.pipe(
    Layer.provide(layerSecrets),
    Layer.provideMerge(ManagedPolicy.layer),
    Layer.provideMerge(layerDb),
    Layer.provide(layerConfig),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(NodeServices.layer),
  );
  const layerSecretResolver = SecretResolver.layer.pipe(
    Layer.provide(layerSettings),
    Layer.provide(layerConfig),
    Layer.provide(NodeServices.layer),
  );
  const layerBaseSessionStore = SessionStore.layer.pipe(
    Layer.provide(layerDb),
    Layer.provide(layerSecrets),
    Layer.provide(layerEnvId),
    Layer.provide(layerConfig),
    Layer.provide(NodeServices.layer),
    Layer.provide(NodeCrypto.layer),
  );
  const layerSessionStore = options?.wrapSessionStore
    ? Layer.effect(
        SessionStore.SessionStore,
        Effect.map(SessionStore.SessionStore, options.wrapSessionStore),
      ).pipe(Layer.provide(layerBaseSessionStore))
    : layerBaseSessionStore;
  const layerEventInfra = Layer.mergeAll(
    OrchestrationEventStore.layer,
    OrchestrationCommandReceipts.layer,
  ).pipe(Layer.provide(layerDb));
  const layerEventStore = EventStore.layerFromOrchestrationEventStore.pipe(
    Layer.provide(layerEventInfra),
  );
  const layerReceipts = CommandReceiptStore.layerFromApplicationReceipts.pipe(
    Layer.provide(layerEventInfra),
  );
  const stubCodexAdapter = {
    instanceId: ProviderInstanceId.make("codex"),
    driver: ProviderDriverKind.make("codex"),
    getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: () => Effect.die("No provider process needed for Promachos voice tests"),
  } as ProviderAdapter.ProviderAdapter["Service"];
  const layerAdapterRegistry = ProviderAdapterRegistry.layerFromAdapters([stubCodexAdapter]);
  const layerOrchestration = ProviderReplayHarness.layerWithRegistry(
    { name: "promachos-voice" },
    layerAdapterRegistry,
    {
      databaseLayer: layerDb,
      runEffectWorker: false,
    },
  );
  const layerProjectStore = ProjectStore.layer.pipe(Layer.provide(layerDb));
  const layerBaseVoiceStore = PromachosVoiceStore.layer.pipe(Layer.provide(layerDb));
  const layerVoiceStore = options?.wrapVoiceStore
    ? Layer.effect(
        PromachosVoiceStore.PromachosVoiceStore,
        Effect.map(PromachosVoiceStore.PromachosVoiceStore, options.wrapVoiceStore),
      ).pipe(Layer.provide(layerBaseVoiceStore))
    : layerBaseVoiceStore;
  const layerVoiceEventSink = options?.wrapEventSink
    ? Layer.effect(
        EventSink.EventSinkV2,
        Effect.map(EventSink.EventSinkV2, options.wrapEventSink),
      ).pipe(Layer.provide(layerOrchestration))
    : layerOrchestration;
  const layerOptionalPrism =
    options?.prismService !== undefined && options?.providerRegistry !== undefined
      ? Layer.mergeAll(
          Layer.succeed(Prism.PrismService, options.prismService),
          Layer.succeed(ProviderRegistry.ProviderRegistry, options.providerRegistry),
          layerAdapterRegistry,
        )
      : Layer.empty;
  const layerVoiceConfig = PromachosVoiceConfig.makeLayer({
    endpointUrl: fakeGemini.endpointUrl,
    admissionTokenTtl: Duration.seconds(30),
    disconnectGrace: Duration.millis(80),
    idleTimeout: Duration.seconds(30),
    maxDuration: Duration.seconds(60),
    setupTimeout: Duration.seconds(5),
    titleGenerationTimeout: Duration.seconds(2),
    titleGenerator: ({ entries }) =>
      Effect.succeed(entries.length > 0 ? "Sprint planning check-in" : null),
    ...options?.configOverrides,
  });

  const layerBaseRuntime = Layer.mergeAll(
    NodeCrypto.layer,
    NodeCrypto.layerDigest,
    NodeServices.layer,
  );

  const layerVoiceService = PromachosVoiceService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerVoiceStore,
        layerVoiceConfig,
        layerSettings,
        layerSecretResolver,
        layerSessionStore,
        layerOrchestration,
        layerVoiceEventSink,
        layerProjectStore,
        layerEventStore,
        layerReceipts,
        IdAllocator.layer,
        layerOptionalPrism,
      ).pipe(Layer.provideMerge(layerBaseRuntime)),
    ),
  );

  const layerAll = Layer.mergeAll(
    layerDb,
    layerConfig,
    layerSecrets,
    layerSettings,
    layerSecretResolver,
    layerSessionStore,
    layerEventInfra,
    layerEventStore,
    layerReceipts,
    layerOrchestration,
    layerProjectStore,
    IdAllocator.layer,
    layerVoiceStore,
    layerVoiceService,
    Logger.layer([captureLogger]),
  ).pipe(Layer.provideMerge(layerBaseRuntime));

  const context = yield* Layer.buildWithScope(layerAll, scope);

  const nativeHttp = guardHttpResponseWriteErrors(NodeHttp.createServer());
  const httpLayer = ResourceWebSocketServer.layer(() => nativeHttp, {
    host: "127.0.0.1",
    port: 0,
    gracefulShutdownTimeout: "10 millis",
    websocket: { perMessageDeflate: true },
  });
  const routeLayer = HttpRouter.serve(promachosVoiceRouteLayer, { disableLogger: true }).pipe(
    Layer.provide(Layer.succeedContext(context)),
    Layer.provideMerge(httpLayer),
  );
  const httpCtx = yield* Layer.buildWithScope(routeLayer, scope);
  const httpServer = Context.get(httpCtx, HttpServer.HttpServer);
  const origin = HttpServer.formatAddress(httpServer.address);
  const wsOrigin = origin.replace(/^http:/, "ws:");

  const settingsSvc = Context.get(context, ServerSettingsModule.ServerSettingsService);
  const projectStore = Context.get(context, ProjectStore.ProjectStoreV2);
  const orchestrator = Context.get(context, Orchestrator.OrchestratorV2);
  const projections = Context.get(context, ProjectionStore.ProjectionStoreV2);
  const eventSink = Context.get(context, EventSink.EventSinkV2);
  const ids = Context.get(context, IdAllocator.IdAllocatorV2);
  const sessions = Context.get(context, SessionStore.SessionStore);
  const voice = Context.get(context, PromachosVoiceService.PromachosVoiceService);
  const voiceStore = Context.get(context, PromachosVoiceStore.PromachosVoiceStore);

  const homeProjectId = ProjectId.make("proj-promachos-home");
  const codeProjectId = ProjectId.make("proj-code");
  const seedIso = IsoDateTime.make("2026-12-09T10:00:00.000Z");
  if (options?.seedProjects !== false) {
    yield* projectStore.apply({
      sequence: 0,
      eventId: EventId.make(`created:${homeProjectId}`),
      aggregateKind: "project",
      aggregateId: homeProjectId,
      occurredAt: seedIso,
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId: homeProjectId,
        title: "Promachos Home",
        workspaceRoot: homeDir,
        defaultModelSelection: null,
        scripts: [],
        createdAt: seedIso,
        updatedAt: seedIso,
      },
    });
    yield* projectStore.apply({
      sequence: 0,
      eventId: EventId.make(`created:${codeProjectId}`),
      aggregateKind: "project",
      aggregateId: codeProjectId,
      occurredAt: seedIso,
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId: codeProjectId,
        title: "Code Project",
        workspaceRoot: otherProjectDir,
        defaultModelSelection: null,
        scripts: [],
        createdAt: seedIso,
        updatedAt: seedIso,
      },
    });
  }
  const homeProject = { id: homeProjectId, workspaceRoot: homeDir };
  const codeProject = { id: codeProjectId, workspaceRoot: otherProjectDir };

  yield* settingsSvc.updateSettings({
    promachosHome: options?.setPromachosHome === false ? null : homeProject.id,
    defaultModelSelection: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5.4",
    },
    cloudSpeechCredentials: {
      gemini:
        options?.seedGeminiKey === undefined ? TEST_GEMINI_API_KEY : (options.seedGeminiKey ?? ""),
    },
  });

  const issueAuthSession = (
    scopes: ReadonlyArray<(typeof AuthStandardClientScopes)[number]> = AuthStandardClientScopes,
    label = "Test client",
  ) =>
    Effect.gen(function* () {
      const issued = yield* sessions.issue({
        subject: `test-subject:${label}`,
        method: "dpop-access-token",
        scopes,
        proofKeyThumbprint: `thumb-${label}`,
        ttl: Duration.hours(1),
        client: { label, deviceType: "desktop" },
      });
      return {
        sessionId: issued.sessionId,
        subject: `test-subject:${label}`,
        method: "dpop-access-token" as const,
        scopes: issued.scopes,
        proofKeyThumbprint: `thumb-${label}`,
      } satisfies EnvironmentAuth.AuthenticatedSession;
    });

  const createThread = (params: {
    readonly threadId: ThreadId;
    readonly projectId?: ProjectId;
    readonly prismRole?: "promachos";
    readonly title?: string;
    readonly bare?: boolean;
    readonly subagentParentThreadId?: ThreadId;
  }) =>
    Effect.gen(function* () {
      const projectId = params.projectId ?? homeProject.id;
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`test:create:${params.threadId}`),
        threadId: params.threadId,
        projectId,
        title: params.title ?? "Promachos chat",
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4",
        },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "server",
        ...(params.prismRole ? { prismRole: params.prismRole } : {}),
        ...(params.bare ? { bare: { additions: [] } } : {}),
        ...(params.subagentParentThreadId
          ? {
              linkOrigin: {
                sessionId: "remote-link-1",
                label: "Remote environment",
              },
              delegatedFrom: {
                environmentId: EnvironmentId.make("remote-env-1"),
                threadId: params.subagentParentThreadId,
                title: "Parent thread",
              },
            }
          : {}),
      });
    });

  return {
    fakeGemini,
    wsOrigin,
    origin,
    homeProject,
    codeProject,
    settingsSvc,
    orchestrator,
    projections,
    eventSink,
    ids,
    sessions,
    voice,
    voiceStore,
    issueAuthSession,
    createThread,
    capturedLogs,
  };
});

describe("Promachos Gemini Live voice engine (#1224)", () => {
  it.effect(
    "keeps gemini out of HTTP batch STT CloudSpeechProvider and preserves old-row/old-client system_notice compatibility",
    () =>
      Effect.gen(function* () {
        // CloudSpeechProvider must NEVER include gemini (batch HTTP STT stays untouched).
        assert.isFalse(isCloudSpeechProvider("gemini"));
        assert.isTrue(isCloudSpeechProvider("openai"));

        // Promachos voice defaults decode cleanly with gemini-4-live and speed 1.0.
        const decodedSettings = yield* decodeServerSettingsEffect({});
        assert.deepEqual(decodedSettings.promachosVoice, DEFAULT_PROMACHOS_VOICE_SETTINGS);
        assert.equal(decodedSettings.promachosVoice.model, DEFAULT_PROMACHOS_VOICE_MODEL);
        assert.equal(decodedSettings.promachosVoice.voice, DEFAULT_PROMACHOS_VOICE_NAME);
        assert.equal(decodedSettings.promachosVoice.speed, DEFAULT_PROMACHOS_VOICE_SPEED);
        assert.equal(decodedSettings.promachosVoice.language, DEFAULT_PROMACHOS_VOICE_LANGUAGE);
        assert.include(PROMACHOS_VOICE_PRESET_VOICES, DEFAULT_PROMACHOS_VOICE_NAME);
        assert.equal(clampPromachosVoiceSpeed(0.1), MIN_PROMACHOS_VOICE_SPEED);
        assert.equal(clampPromachosVoiceSpeed(5.0), MAX_PROMACHOS_VOICE_SPEED);
        assert.equal(decodedSettings.cloudSpeechCredentials.gemini, "");

        // Old system_notice rows without voiceCallReceipt still decode cleanly.
        const oldRowJson = {
          id: "item-old",
          threadId: "thread-1",
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed",
          title: "Old notice",
          startedAt: "2026-12-09T10:00:00.000Z",
          completedAt: "2026-12-09T10:00:00.000Z",
          updatedAt: "2026-12-09T10:00:00.000Z",
          type: "system_notice",
          message: "Legacy message",
        };
        const decodedOld = yield* decodeTurnItemJsonEffect(oldRowJson);
        assert.equal(decodedOld.type, "system_notice");
        if (decodedOld.type === "system_notice") {
          assert.isUndefined(decodedOld.voiceCallReceipt);
          assert.equal(decodedOld.message, "Legacy message");
        }

        // New system_notice with voiceCallReceipt round-trips cleanly and carries readable message for old clients.
        const receiptRow = yield* decodeTurnItemJsonEffect({
          ...oldRowJson,
          id: "item-voice-1",
          message: "Sprint planning · 02:15",
          voiceCallReceipt: {
            callId: "voice:call-1",
            title: "Sprint planning",
            durationSeconds: 135,
            startedAt: "2026-12-09T10:00:00.000Z",
            endedAt: "2026-12-09T10:02:15.000Z",
            entryCount: 4,
            endReason: "hangup",
          },
        });
        assert.equal(receiptRow.type, "system_notice");
        if (receiptRow.type === "system_notice") {
          assert.equal(
            receiptRow.voiceCallReceipt?.callId,
            PromachosVoiceCallId.make("voice:call-1"),
          );
          assert.equal(receiptRow.voiceCallReceipt?.durationSeconds, 135);
          assert.equal(receiptRow.message, "Sprint planning · 02:15");
        }
        const liveEncoded = yield* encodeTurnItemEffect(receiptRow);
        assert.equal(liveEncoded.type, "system_notice");
      }),
  );

  it.live(
    "enforces RPC auth, thread eligibility, draft materialization, single-active-call busy, and single-use WS token rules",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const operateSession = yield* h.issueAuthSession(AuthStandardClientScopes, "operator");
        const readOnlySession = yield* h.issueAuthSession([AuthOrchestrationReadScope], "reader");

        const promachosThreadId = ThreadId.make("thread-promachos-1");
        yield* h.createThread({ threadId: promachosThreadId, prismRole: "promachos" });

        const codeThreadId = ThreadId.make("thread-code-1");
        yield* h.createThread({ threadId: codeThreadId, projectId: h.codeProject.id });

        const subagentThreadId = ThreadId.make("thread-subagent-1");
        yield* h.createThread({
          threadId: subagentThreadId,
          projectId: h.homeProject.id,
          subagentParentThreadId: promachosThreadId,
        });

        const bareThreadId = ThreadId.make("thread-bare-1");
        yield* h.createThread({
          threadId: bareThreadId,
          projectId: h.homeProject.id,
          prismRole: "promachos",
          bare: true,
        });

        // Read-only session rejected before opening any Gemini WS.
        const readOnlyResult = yield* h.voice
          .startVoiceCall(readOnlySession, { threadId: promachosThreadId })
          .pipe(Effect.result);
        assert.equal(readOnlyResult._tag, "Failure");
        if (readOnlyResult._tag === "Failure") {
          assert.equal(readOnlyResult.failure.code, "thread_ineligible");
        }

        // Non-Promachos, subagent, and bare threads rejected before opening any Gemini WS.
        for (const ineligible of [codeThreadId, subagentThreadId, bareThreadId]) {
          const res = yield* h.voice
            .startVoiceCall(operateSession, { threadId: ineligible })
            .pipe(Effect.result);
          assert.equal(res._tag, "Failure");
          if (res._tag === "Failure") {
            assert.equal(res.failure.code, "thread_ineligible");
          }
        }
        assert.equal(h.fakeGemini.connectionCount(), 0);

        // Materializing an unsent Promachos draft creates a real Promachos thread and issues a call token.
        const started = yield* h.voice.startVoiceCall(operateSession, {
          materializeDraft: {
            commandId: CommandId.make("draft-voice-1"),
            title: "Morning catchup",
          },
        });
        assert.equal(started.wsPath, PROMACHOS_VOICE_WS_PATH);
        assert.equal(started.model, DEFAULT_PROMACHOS_VOICE_MODEL);
        assert.equal(started.inputSampleRate, PROMACHOS_VOICE_INPUT_SAMPLE_RATE);
        assert.equal(started.outputSampleRate, PROMACHOS_VOICE_OUTPUT_SAMPLE_RATE);

        // Second concurrent start atomically fails with explicit busy.
        const busyResult = yield* h.voice
          .startVoiceCall(operateSession, { threadId: promachosThreadId })
          .pipe(Effect.result);
        assert.equal(busyResult._tag, "Failure");
        if (busyResult._tag === "Failure") {
          assert.equal(busyResult.failure.code, "busy");
          assert.equal(busyResult.failure.activeCallId, started.callId);
          assert.equal(busyResult.failure.activeThreadId, started.threadId);
        }

        // Wrong token or mismatched callId/threadId rejected with HTTP 401 without consuming the slot.
        const wrongTokenStatus = yield* expectWsUpgradeRejected(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=wrong-token`,
        );
        assert.equal(wrongTokenStatus, 401);

        const wrongBindingStatus = yield* expectWsUpgradeRejected(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}&threadId=other-thread`,
        );
        assert.equal(wrongBindingStatus, 401);

        // Valid first connection succeeds with perMessageDeflate disabled.
        const wsUrl = `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}&callId=${encodeURIComponent(started.callId)}&threadId=${encodeURIComponent(started.threadId)}`;
        const client = yield* connectClientVoiceWs(wsUrl);
        assert.isUndefined(client.upgradeHeaders["sec-websocket-extensions"]);

        const readyFrame = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "ready",
        );
        assert.equal(readyFrame.callId, started.callId);

        // Reusing the already-consumed single-use token is rejected with HTTP 401.
        const reuseStatus = yield* expectWsUpgradeRejected(wsUrl);
        assert.equal(reuseStatus, 401);

        // Clean hangup frees the slot and emits one receipt.
        yield* client.sendJson({ type: "hangup" });
        const endedFrame = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.equal(endedFrame.endReason, "hangup");
        yield* Deferred.await(client.closed);

        // Expired admission token (zero TTL) is rejected with HTTP 401 and releases the slot immediately (no sleep).
        const hExpired = yield* makeHarness({
          configOverrides: {
            admissionTokenTtl: Duration.zero,
          },
        });
        const expSession = yield* hExpired.issueAuthSession(AuthStandardClientScopes, "exp-user");
        const expThread = ThreadId.make("thread-expired-token");
        yield* hExpired.createThread({ threadId: expThread, prismRole: "promachos" });
        const expiring = yield* hExpired.voice.startVoiceCall(expSession, {
          threadId: expThread,
        });
        const expiredStatus = yield* expectWsUpgradeRejected(
          `${hExpired.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(expiring.token)}`,
        );
        assert.equal(expiredStatus, 401);

        // After expiry, a new start succeeds cleanly.
        const nextStart = yield* hExpired.voice.startVoiceCall(expSession, {
          threadId: expThread,
        });
        assert.notEqual(nextStart.callId, expiring.callId);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "bridges setup payload (x-goog-api-key only, no secret leaks), bidirectional PCM16, GoAway resumption, mid-call settings, barge-in without stopping agent, toolCallCancellation, approval refusal vs question answering, and transcript RPC",
    () =>
      Effect.gen(function* () {
        let rejectThirdSetup = true;
        const h = yield* makeHarness({
          seedPromachosHomeAgentsMd: "# Promachos Home\nCall me Promachos. Be sharp and concise.",
          rejectSetupOnConnection: (index) => {
            // Connection 0: initial connect (accept)
            // Connection 1: GoAway resumption (accept)
            // Connection 2: mid-call voice change (reject once to test honest fallback!)
            if (index === 2 && rejectThirdSetup) {
              rejectThirdSetup = false;
              return { code: 1008, reason: "Voice change not allowed during session resumption" };
            }
            return null;
          },
        });

        const operateSession = yield* h.issueAuthSession(AuthStandardClientScopes, "operator");
        const readOnlySession = yield* h.issueAuthSession([AuthOrchestrationReadScope], "reader");
        const threadId = ThreadId.make("thread-live-bridge");
        yield* h.createThread({ threadId, prismRole: "promachos" });

        // Seed prior user-visible conversation so setup systemInstruction includes it.
        const seedRunId = RunId.make("run-seed-1");
        const nowUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 12, 0, 0));
        yield* h.eventSink.write({
          events: [
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:provider-thread"),
              }),
              type: "provider-thread.updated",
              threadId,
              occurredAt: nowUtc,
              payload: {
                id: ProviderThreadId.make("pt-seed-1"),
                driver: ProviderDriverKind.make("codex"),
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerSessionId: null,
                appThreadId: threadId,
                ownerNodeId: null,
                nativeThreadRef: {
                  driver: ProviderDriverKind.make("codex"),
                  nativeId: "native-seed-1",
                  strength: "strong",
                },
                nativeConversationHeadRef: null,
                status: "active",
                firstRunOrdinal: 1,
                lastRunOrdinal: 1,
                handoffIds: [],
                forkedFrom: null,
                createdAt: nowUtc,
                updatedAt: nowUtc,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:run"),
              }),
              type: "run.created",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: seedRunId,
                threadId,
                ordinal: 1,
                status: "running",
                userMessageId: MessageId.make("msg-seed-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-seed-1"),
                rootNodeId: NodeId.make("node-seed-1"),
                activeAttemptId: null,
                requestedAt: nowUtc,
                startedAt: nowUtc,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:root-node"),
              }),
              type: "node.updated",
              threadId,
              runId: seedRunId,
              nodeId: NodeId.make("node-seed-1"),
              occurredAt: nowUtc,
              payload: {
                id: NodeId.make("node-seed-1"),
                threadId,
                runId: seedRunId,
                parentNodeId: null,
                rootNodeId: NodeId.make("node-seed-1"),
                kind: "root_turn",
                status: "running",
                countsForRun: true,
                providerThreadId: ProviderThreadId.make("pt-seed-1"),
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: null,
                checkpointScopeId: null,
                startedAt: nowUtc,
                completedAt: null,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:user-msg"),
              }),
              type: "turn-item.updated",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: TurnItemId.make("item-seed-user"),
                threadId,
                runId: seedRunId,
                nodeId: NodeId.make("node-seed-1"),
                providerThreadId: ProviderThreadId.make("pt-seed-1"),
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "completed",
                title: null,
                startedAt: nowUtc,
                completedAt: nowUtc,
                updatedAt: nowUtc,
                type: "user_message",
                messageId: MessageId.make("msg-seed-1"),
                inputIntent: "turn_start",
                text: "Please check the release checklist for Friday.",
                attachments: [],
                createdBy: "user",
                creationSource: "server",
              },
            },
            // Seed a pending approval_request and a pending user_input_request on the running turn.
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:approval-req"),
              }),
              type: "runtime-request.updated",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: RuntimeRequestId.make("req-approval-1"),
                nodeId: NodeId.make("node-seed-1"),
                providerTurnId: null,
                nativeRequestRef: null,
                kind: "command",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: nowUtc,
                resolvedAt: null,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:approval-item"),
              }),
              type: "turn-item.updated",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: TurnItemId.make("item-approval-1"),
                threadId,
                runId: seedRunId,
                nodeId: NodeId.make("node-seed-1"),
                providerThreadId: ProviderThreadId.make("pt-seed-1"),
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "pending",
                title: "Command approval",
                startedAt: nowUtc,
                completedAt: null,
                updatedAt: nowUtc,
                type: "approval_request",
                requestId: RuntimeRequestId.make("req-approval-1"),
                requestKind: "command",
                prompt: "Run rm -rf dist",
                reason: "Needs destructive approval",
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:question-req"),
              }),
              type: "runtime-request.updated",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: RuntimeRequestId.make("req-question-1"),
                nodeId: NodeId.make("node-seed-1"),
                providerTurnId: null,
                nativeRequestRef: null,
                kind: "user_input",
                status: "pending",
                responseCapability: { type: "message" },
                createdAt: nowUtc,
                resolvedAt: null,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("seed:question-item"),
              }),
              type: "turn-item.updated",
              threadId,
              runId: seedRunId,
              occurredAt: nowUtc,
              payload: {
                id: TurnItemId.make("item-question-1"),
                threadId,
                runId: seedRunId,
                nodeId: NodeId.make("node-seed-1"),
                providerThreadId: ProviderThreadId.make("pt-seed-1"),
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "pending",
                title: "Question",
                startedAt: nowUtc,
                completedAt: null,
                updatedAt: nowUtc,
                type: "user_input_request",
                requestId: RuntimeRequestId.make("req-question-1"),
                questions: [
                  {
                    id: "branch",
                    header: "Target branch",
                    question: "Which target branch should we ship?",
                    options: [
                      { label: "main", description: "Main branch" },
                      { label: "release", description: "Release branch" },
                    ],
                  },
                ],
              },
            },
          ],
        });

        const started = yield* h.voice.startVoiceCall(operateSession, {
          threadId,
          voice: "Kore",
          language: "en-US",
          speed: 1.25,
        });
        const wsUrl = `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`;
        const client = yield* connectClientVoiceWs(wsUrl);
        const conn0 = yield* h.fakeGemini.nextConnection;

        // 1. Verify auth header ONLY (no API key in URL, no traceparent) and full setup payload.
        assert.equal(conn0.headers["x-goog-api-key"], TEST_GEMINI_API_KEY);
        assert.isUndefined(conn0.headers["traceparent"]);
        assert.notInclude(conn0.url, TEST_GEMINI_API_KEY);
        assert.notInclude(conn0.url, "key=");

        const setupMsg = yield* Deferred.await(conn0.setupDeferred);
        const setup = setupMsg.setup as Record<string, unknown>;
        assert.equal(setup.model, `models/${DEFAULT_PROMACHOS_VOICE_MODEL}`);
        assert.deepEqual(setup.contextWindowCompression, { slidingWindow: {} });
        assert.deepEqual(setup.sessionResumption, {});
        assert.deepEqual(setup.inputAudioTranscription, {});
        assert.deepEqual(setup.outputAudioTranscription, {});
        const genConfig = setup.generationConfig as Record<string, unknown>;
        assert.deepEqual(genConfig.responseModalities, ["AUDIO"]);
        assert.deepEqual(genConfig.thinkingConfig, { thinkingLevel: "MEDIUM" });
        assert.isUndefined((genConfig.thinkingConfig as Record<string, unknown>).thinkingBudget);
        const sysInst = setup.systemInstruction as { parts: Array<{ text: string }> };
        assert.include(sysInst.parts[0]!.text, "Call me Promachos.");
        assert.include(sysInst.parts[0]!.text, "Please check the release checklist for Friday.");
        assert.include(sysInst.parts[0]!.text, "approval_request");
        const toolDecls = (
          setup.tools as Array<{
            functionDeclarations: Array<{ name: string; behavior?: string }>;
          }>
        )[0]!.functionDeclarations;
        assert.includeMembers(
          toolDecls.map((d) => d.name),
          [
            "send_message",
            "steer",
            "interrupt",
            "get_status",
            "answer_request",
            "read_file",
            "run_command",
            "delegate_task",
            "t3_tool_search",
            "t3_tool_call",
          ],
        );
        for (const decl of toolDecls) {
          assert.equal(decl.behavior, "NON_BLOCKING");
        }

        yield* takeMatchingFrame(client.jsonFrames, (frame) => frame.type === "ready");

        // 2. Binary PCM16 relay in both directions (16 kHz up, 24 kHz down).
        const upPcm = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
        yield* client.sendBinary(upPcm);
        const receivedAudioMsg = yield* conn0.messages.take;
        const realtimeAudio = (
          receivedAudioMsg.realtimeInput as { audio: { mimeType: string; data: string } }
        ).audio;
        assert.equal(realtimeAudio.mimeType, "audio/pcm;rate=16000");
        assert.deepEqual(Uint8Array.from(Buffer.from(realtimeAudio.data, "base64")), upPcm);

        const downPcm = new Uint8Array([9, 10, 11, 12, 13, 14, 15, 16]);
        yield* conn0.sendJson({
          serverContent: {
            modelTurn: {
              parts: [
                {
                  inlineData: {
                    mimeType: "audio/pcm;rate=24000",
                    data: Buffer.from(downPcm).toString("base64"),
                  },
                },
              ],
            },
          },
        });
        const receivedDownPcm = yield* Queue.take(client.binaryFrames);
        assert.deepEqual(receivedDownPcm, downPcm);

        // 3. Barge-in (`serverContent.interrupted`) flushes client playback WITHOUT stopping active coding run!
        yield* conn0.sendJson({
          serverContent: {
            inputTranscription: { text: "Wait, ship codename Orion on Friday.", finished: true },
            outputTranscription: { text: "Got it, noting codename Orion", finished: false },
          },
        });
        yield* conn0.sendJson({
          serverContent: { interrupted: true },
        });
        const flushFrame = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "playback_flush" && frame.reason === "barge_in",
        );
        assert.equal(flushFrame.reason, "barge_in");
        const runsAfterBargeIn = (yield* h.projections.getThreadRecords(threadId, ["runs"])).runs;
        assert.equal(runsAfterBargeIn.find((r) => r.id === seedRunId)?.status, "running");

        // 4. `answer_request` MUST explicitly refuse `approval_request` while succeeding for `user_input_request`.
        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [
              {
                id: "tc-approval-1",
                name: "answer_request",
                args: { requestId: "req-approval-1", answers: { decision: "approve" } },
              },
              {
                id: "tc-question-1",
                name: "answer_request",
                args: { requestId: "req-question-1", answers: { branch: "main" } },
              },
            ],
          },
        });
        const toolResp1 = yield* conn0.messages.take;
        const toolResp2 = yield* conn0.messages.take;
        const allToolResponses = [toolResp1, toolResp2].flatMap(
          (msg) =>
            (
              msg.toolResponse as {
                functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
              }
            ).functionResponses,
        );
        const approvalResp = allToolResponses.find((r) => r.id === "tc-approval-1");
        const questionResp = allToolResponses.find((r) => r.id === "tc-question-1");
        assert.isDefined(approvalResp);
        assert.equal(approvalResp!.response.status, "refused");
        assert.equal(approvalResp!.response.reason, "approval_requires_chat_confirmation");
        assert.include(String(approvalResp!.response.message), "Approve or Deny");
        assert.isDefined(questionResp);
        assert.equal(
          questionResp!.response.status,
          "accepted",
          `Unexpected answer_request response: ${encodeUnknownJson(questionResp!.response)}`,
        );

        // Verify approval_request is STILL pending (never answered over voice!), while user_input_request was resolved!
        const reqsAfter = (yield* h.projections.getThreadRecords(threadId, ["runtimeRequests"]))
          .runtimeRequests;
        assert.equal(
          reqsAfter.find((r) => r.id === RuntimeRequestId.make("req-approval-1"))?.status,
          "pending",
        );
        assert.equal(
          reqsAfter.find((r) => r.id === RuntimeRequestId.make("req-question-1"))?.status,
          "resolved",
        );

        // 5. `toolCallCancellation.ids` cleanly cancels a tool call and suppresses sending a toolResponse.
        yield* conn0.sendJson({
          toolCallCancellation: { ids: ["tc-cancelled-1"] },
        });
        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [{ id: "tc-cancelled-1", name: "get_status", args: {} }],
          },
        });
        // Follow immediately with a non-cancelled get_status so we prove tc-cancelled-1 never produced a toolResponse.
        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [{ id: "tc-status-ok", name: "get_status", args: {} }],
          },
        });
        const statusRespMsg = yield* conn0.messages.take;
        const statusResps = (
          statusRespMsg.toolResponse as {
            functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
          }
        ).functionResponses;
        assert.equal(statusResps.length, 1);
        assert.equal(statusResps[0]!.id, "tc-status-ok");
        assert.equal(statusResps[0]!.response.status, "ok");

        const takeToolResponse = (
          inbox: AsyncInbox<Record<string, unknown>>,
          expectedId?: string,
        ) =>
          Effect.gen(function* () {
            while (true) {
              const msg = yield* takeMatchingInboxMessage(inbox, (m) => "toolResponse" in m);
              const responses = (
                msg.toolResponse as {
                  functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
                }
              ).functionResponses;
              if (expectedId === undefined) return responses;
              const match = responses.find((r) => r.id === expectedId);
              if (match !== undefined) return [match];
            }
          });

        // 5b. Non-blocking thread tools: `steer`, `send_message`, and `interrupt` dispatch real commands and return receipts.
        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-steer-1", name: "steer", args: { text: "Focus on unit tests first." } },
            ],
          },
        });
        const steerResp = (yield* takeToolResponse(conn0.messages, "tc-steer-1"))[0]!;
        assert.equal(steerResp.id, "tc-steer-1");
        assert.equal(steerResp.response.status, "accepted");

        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [
              {
                id: "tc-send-1",
                name: "send_message",
                args: { text: "Then summarize the test coverage." },
              },
            ],
          },
        });
        const sendResp = (yield* takeToolResponse(conn0.messages, "tc-send-1"))[0]!;
        assert.equal(sendResp.id, "tc-send-1");
        assert.equal(sendResp.response.status, "accepted");

        yield* conn0.sendJson({
          toolCall: {
            functionCalls: [{ id: "tc-interrupt-1", name: "interrupt", args: {} }],
          },
        });
        const interruptResp = (yield* takeToolResponse(conn0.messages, "tc-interrupt-1"))[0]!;
        assert.equal(interruptResp.id, "tc-interrupt-1");
        assert.equal(interruptResp.response.status, "accepted");

        // 6. `sessionResumptionUpdate` + `GoAway` transparently reconnects upstream without dropping client WS.
        yield* conn0.sendJson({
          sessionResumptionUpdate: { newHandle: "resume-handle-abc", resumable: true },
        });
        yield* conn0.sendJson({
          goAway: { timeLeft: "5s" },
        });
        const conn1 = yield* h.fakeGemini.nextConnection;
        const setup1 = (yield* Deferred.await(conn1.setupDeferred)).setup as Record<
          string,
          unknown
        >;
        assert.deepEqual(setup1.sessionResumption, { handle: "resume-handle-abc" });
        yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "state" && frame.state === "reconnecting",
        );
        yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "state" && frame.state === "listening",
        );

        // Audio continues flowing on resumed conn1.
        const postResumePcm = new Uint8Array([21, 22, 23, 24]);
        yield* client.sendBinary(postResumePcm);
        const resumedAudioMsg = yield* conn1.messages.take;
        const resumedAudio = (resumedAudioMsg.realtimeInput as { audio: { data: string } }).audio;
        assert.deepEqual(Uint8Array.from(Buffer.from(resumedAudio.data, "base64")), postResumePcm);

        // 7. Mid-call voice/language update when resumption rejects it reports appliedImmediately: false honestly.
        yield* client.sendJson({ type: "update_settings", voice: "Fenrir", speed: 1.5 });
        const conn2Rejected = yield* h.fakeGemini.nextConnection;
        yield* Deferred.await(conn2Rejected.setupDeferred);
        const settingsFrame = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "settings_applied",
        );
        assert.equal(settingsFrame.appliedImmediately, false);
        assert.equal(settingsFrame.voice, "Kore");
        assert.equal(settingsFrame.speed, 1.5);
        assert.include(String(settingsFrame.note), "next call");

        // 8. Hangup finalizes call idempotently, emits ONE system_notice (voiceCallReceipt), and loads via read-scoped RPC.
        yield* client.sendJson({ type: "hangup" });
        const endedFrame = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.equal(endedFrame.title, "Sprint planning check-in");
        yield* Deferred.await(client.closed);

        const recordsAfter = yield* h.projections.getThreadRecords(threadId, ["turnItems"]);
        const receiptNotices = recordsAfter.turnItems.filter(
          (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
        );
        assert.equal(receiptNotices.length, 1);
        const notice = receiptNotices[0]!;
        if (notice.type === "system_notice") {
          assert.equal(notice.voiceCallReceipt?.callId, started.callId);
          assert.equal(notice.voiceCallReceipt?.title, "Sprint planning check-in");
          assert.isAtLeast(notice.voiceCallReceipt?.entryCount ?? 0, 2);
        }

        // Read-scoped RPC returns full ordered transcript for read-only session.
        const transcript = yield* h.voice.getVoiceCallTranscript(readOnlySession, {
          threadId,
          callId: started.callId,
        });
        assert.equal(transcript.status, "finalized");
        assert.equal(transcript.title, "Sprint planning check-in");
        assert.isAtLeast(transcript.entries.length, 2);
        assert.equal(transcript.entries[0]!.speaker, "user");
        assert.include(transcript.entries[0]!.text, "codename Orion");

        // Cross-thread lookup is refused (not_found).
        const otherThreadId = ThreadId.make("thread-other-promachos");
        yield* h.createThread({ threadId: otherThreadId, prismRole: "promachos" });
        const crossThread = yield* h.voice
          .getVoiceCallTranscript(readOnlySession, {
            threadId: otherThreadId,
            callId: started.callId,
          })
          .pipe(Effect.result);
        assert.equal(crossThread._tag, "Failure");
        if (crossThread._tag === "Failure") {
          assert.equal(crossThread.failure.code, "not_found");
        }

        // Zero secret leaks in any captured logs!
        assert.notInclude(h.capturedLogs.join("\n"), TEST_GEMINI_API_KEY);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live("immediately tears down active call and upstream WS on live session revocation", () =>
    Effect.gen(function* () {
      const titleBlocked = yield* Deferred.make<void>();
      const titleStarted = yield* Deferred.make<void>();
      const h = yield* makeHarness({
        configOverrides: {
          titleGenerator: () =>
            Deferred.succeed(titleStarted, undefined).pipe(
              Effect.andThen(Deferred.await(titleBlocked)),
              Effect.as("Revoked call title"),
            ),
        },
      });
      const session = yield* h.issueAuthSession(AuthStandardClientScopes, "revocable-device");
      const threadId = ThreadId.make("thread-revoke");
      yield* h.createThread({ threadId, prismRole: "promachos" });

      const started = yield* h.voice.startVoiceCall(session, { threadId });
      const client = yield* connectClientVoiceWs(
        `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`,
      );
      const upstream = yield* h.fakeGemini.nextConnection;
      yield* Deferred.await(upstream.setupDeferred);
      yield* takeMatchingFrame(client.jsonFrames, (frame) => frame.type === "ready");
      yield* upstream.sendJson({
        serverContent: {
          inputTranscription: { text: "Quick update before revoke.", finished: true },
        },
      });
      yield* takeMatchingFrame(
        client.jsonFrames,
        (frame) => frame.type === "transcript" && frame.final === true,
      );

      // Revoke the user's auth session while the call is active.
      yield* h.sessions.revoke(session.sessionId);

      // Both client WS (1008) and upstream Gemini WS tear down BEFORE title generation completes.
      const clientClosed = yield* Deferred.await(client.closed);
      assert.equal(clientClosed.code, 1008);
      yield* Deferred.await(upstream.closed);
      yield* Deferred.await(titleStarted);

      // Now unblock title generation and wait for the receipt event to prove durable finalization.
      const receiptWritten = yield* h.eventSink.stream({ threadId, afterSequence: 0 }).pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "turn-item.updated" &&
            stored.event.payload.type === "system_notice" &&
            stored.event.payload.voiceCallReceipt?.callId === started.callId,
        ),
        Stream.take(1),
        Stream.runCollect,
        Effect.forkScoped,
      );
      yield* Deferred.succeed(titleBlocked, undefined);
      yield* Fiber.join(receiptWritten);

      const stored = yield* h.voiceStore.getCall(threadId, started.callId);
      assert.isTrue(Option.isSome(stored));
      if (Option.isSome(stored)) {
        assert.equal(stored.value.status, "finalized");
        assert.equal(stored.value.endReason, "session_revoked");
      }
    }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "finalizes idempotently with fallback 'Voice chat' title on unexpected disconnect grace expiry and idle timeout",
    () =>
      Effect.gen(function* () {
        // 1. Unexpected client disconnect -> grace expiry -> finalized once with fallback "Voice chat" title.
        const h1 = yield* makeHarness({
          configOverrides: {
            disconnectGrace: Duration.millis(40),
            titleGenerator: () => Effect.succeed(null),
          },
        });
        const session1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "grace-user");
        const thread1 = ThreadId.make("thread-disconnect-grace");
        yield* h1.createThread({ threadId: thread1, prismRole: "promachos" });

        const start1 = yield* h1.voice.startVoiceCall(session1, { threadId: thread1 });
        const client1 = yield* connectClientVoiceWs(
          `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start1.token)}`,
        );
        const upstream1 = yield* h1.fakeGemini.nextConnection;
        yield* Deferred.await(upstream1.setupDeferred);
        yield* takeMatchingFrame(client1.jsonFrames, (frame) => frame.type === "ready");

        // Drop client without sending hangup.
        yield* client1.close();
        yield* Deferred.await(upstream1.closed);

        const stored1 = yield* h1.voiceStore.getCall(thread1, start1.callId);
        assert.isTrue(Option.isSome(stored1));
        if (Option.isSome(stored1)) {
          assert.equal(stored1.value.status, "finalized");
          assert.equal(stored1.value.endReason, "disconnect_timeout");
          assert.equal(stored1.value.title, "Voice chat");
        }
        const notices1 = (yield* h1.projections.getThreadRecords(thread1, [
          "turnItems",
        ])).turnItems.filter(
          (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
        );
        assert.equal(notices1.length, 1);

        // 2. Idle timeout finalizes cleanly with idle_timeout.
        const h2 = yield* makeHarness({
          configOverrides: {
            idleTimeout: Duration.millis(60),
          },
        });
        const session2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "idle-user");
        const thread2 = ThreadId.make("thread-idle-timeout");
        yield* h2.createThread({ threadId: thread2, prismRole: "promachos" });

        const start2 = yield* h2.voice.startVoiceCall(session2, { threadId: thread2 });
        const client2 = yield* connectClientVoiceWs(
          `${h2.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start2.token)}`,
        );
        const upstream2 = yield* h2.fakeGemini.nextConnection;
        yield* Deferred.await(upstream2.setupDeferred);
        yield* takeMatchingFrame(client2.jsonFrames, (frame) => frame.type === "ready");

        const ended2 = yield* takeMatchingFrame(
          client2.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.equal(ended2.endReason, "idle_timeout");
        yield* Deferred.await(client2.closed);
        yield* Deferred.await(upstream2.closed);

        // 3. Hard max duration cap finalizes cleanly with max_duration + fallback persona when AGENTS.md missing.
        const h3 = yield* makeHarness({
          seedPromachosHomeAgentsMd: null,
          configOverrides: {
            maxDuration: Duration.millis(70),
            idleTimeout: Duration.seconds(30),
          },
        });
        const session3 = yield* h3.issueAuthSession(AuthStandardClientScopes, "maxdur-user");
        const thread3 = ThreadId.make("thread-max-duration");
        yield* h3.createThread({ threadId: thread3, prismRole: "promachos" });
        const start3 = yield* h3.voice.startVoiceCall(session3, { threadId: thread3 });
        const client3 = yield* connectClientVoiceWs(
          `${h3.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start3.token)}`,
        );
        const upstream3 = yield* h3.fakeGemini.nextConnection;
        const setup3 = (yield* Deferred.await(upstream3.setupDeferred)).setup as Record<
          string,
          unknown
        >;
        const sysInst3 = setup3.systemInstruction as { parts: Array<{ text: string }> };
        assert.include(sysInst3.parts[0]!.text, "Promachos");
        yield* takeMatchingFrame(client3.jsonFrames, (frame) => frame.type === "ready");
        const ended3 = yield* takeMatchingFrame(
          client3.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.equal(ended3.endReason, "max_duration");
        yield* Deferred.await(client3.closed);
        yield* Deferred.await(upstream3.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live.each([
    ["user", "[[no-reply]]", "reasoning", true],
    ["user", "[[no-reply]]", "command_execution", false],
    ["agent", "[[no-reply]]", "command_execution", false],
    ["user", "\n", "command_execution", false],
    ["agent", "\n", "command_execution", false],
  ] as const)(
    "classifies %s reply %j after 101 %s items before voice startup (visible=%s)",
    ([createdBy, text, itemKind, expectVisible]) =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const threadId = ThreadId.make("voice-long-run");
        yield* h.createThread({ threadId, prismRole: "promachos" });
        const runId = RunId.make("long-run");
        const now = yield* DateTime.now;
        const common = { threadId, runId, occurredAt: now };
        const base = {
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          status: "completed" as const,
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
        };
        const messageId = MessageId.make("user");
        const run = {
          id: runId,
          threadId,
          ordinal: 1,
          userMessageId: messageId,
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          providerInstanceId: ProviderInstanceId.make("codex"),
          providerThreadId: null,
          rootNodeId: NodeId.make("root"),
          activeAttemptId: null,
          requestedAt: now,
          startedAt: now,
          checkpointId: null,
          contextHandoffId: null,
        };
        yield* h.eventSink.write({
          events: [
            {
              ...common,
              id: EventId.make("run"),
              type: "run.created",
              payload: { ...run, status: "running", completedAt: null },
            },
            {
              ...common,
              id: EventId.make("prompt"),
              type: "turn-item.updated",
              payload: {
                ...base,
                id: TurnItemId.make("prompt"),
                ordinal: 1,
                type: "user_message",
                messageId,
                inputIntent: "turn_start",
                text: "Check this",
                attachments: [],
                createdBy,
                creationSource: "server",
              },
            },
            ...Array.from({ length: 101 }, (_, index) => ({
              ...common,
              id: EventId.make("tool" + index),
              type: "turn-item.updated" as const,
              payload:
                itemKind === "reasoning"
                  ? {
                      ...base,
                      id: TurnItemId.make("tool" + index),
                      ordinal: index + 2,
                      type: "reasoning" as const,
                      text: "thinking",
                      streaming: false,
                    }
                  : {
                      ...base,
                      id: TurnItemId.make("tool" + index),
                      ordinal: index + 2,
                      type: "command_execution" as const,
                      input: "git status",
                      output: "clean",
                      exitCode: 0,
                    },
            })),
          ],
        });
        const narrate = makeThreadNarrator(h.projections, threadId, 103);
        const reply = yield* narrate({
          sequence: 104,
          commandId: null,
          event: {
            ...common,
            id: EventId.make("reply"),
            type: "turn-item.updated",
            payload: {
              ...base,
              id: TurnItemId.make("reply"),
              ordinal: 103,
              type: "assistant_message",
              messageId: MessageId.make("reply"),
              text,
              streaming: false,
            },
          },
        });
        const completion = yield* narrate({
          sequence: 105,
          commandId: null,
          event: {
            ...common,
            id: EventId.make("end"),
            type: "run.updated",
            payload: { ...run, status: "completed", completedAt: now },
          },
        });
        assert.equal(reply !== null, expectVisible);
        assert.equal(completion !== null, expectVisible);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.effect(
    "cursor-tracked narration forwards replies, status transitions, questions, and approvals while excluding voice receipts, raw tool logs, and secret requests",
    () =>
      Effect.sync(() => {
        const state = createNarrationState(10);
        const threadId = ThreadId.make("thread-narration");
        const runId = RunId.make("run-1");
        const now = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 12, 0, 0));

        const baseItem = {
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
        };

        // Sequence <= cursor is ignored.
        assert.isNull(
          formatThreadEventForNarration(
            {
              sequence: 10,
              commandId: null,
              event: {
                id: "ev-10" as never,
                type: "turn-item.updated",
                threadId,
                occurredAt: now,
                payload: {
                  ...baseItem,
                  id: TurnItemId.make("item-old"),
                  status: "completed",
                  type: "assistant_message",
                  messageId: MessageId.make("msg-old"),
                  text: "Old reply",
                  streaming: false,
                },
              },
            },
            state,
          ),
        );

        // Voice call receipt notice is EXCLUDED.
        assert.isNull(
          formatThreadEventForNarration(
            {
              sequence: 11,
              commandId: null,
              event: {
                id: "ev-11" as never,
                type: "turn-item.updated",
                threadId,
                occurredAt: now,
                payload: {
                  ...baseItem,
                  id: TurnItemId.make("item-receipt"),
                  status: "completed",
                  type: "system_notice",
                  message: "Voice chat · 00:45",
                  voiceCallReceipt: {
                    callId: PromachosVoiceCallId.make("voice:1"),
                    title: "Voice chat",
                    durationSeconds: 45,
                    startedAt: IsoDateTime.make("2026-12-09T12:00:00.000Z"),
                    endedAt: IsoDateTime.make("2026-12-09T12:00:45.000Z"),
                    entryCount: 2,
                  },
                },
              },
            },
            state,
          ),
        );

        // Raw command_execution log is EXCLUDED.
        assert.isNull(
          formatThreadEventForNarration(
            {
              sequence: 12,
              commandId: null,
              event: {
                id: "ev-12" as never,
                type: "turn-item.updated",
                threadId,
                occurredAt: now,
                payload: {
                  ...baseItem,
                  id: TurnItemId.make("item-cmd"),
                  status: "completed",
                  type: "command_execution",
                  input: "git status",
                  output: "clean",
                  exitCode: 0,
                },
              },
            },
            state,
          ),
        );

        // secret_request is EXCLUDED.
        assert.isNull(
          formatThreadEventForNarration(
            {
              sequence: 13,
              commandId: null,
              event: {
                id: "ev-13" as never,
                type: "turn-item.updated",
                threadId,
                occurredAt: now,
                payload: {
                  ...baseItem,
                  id: TurnItemId.make("item-secret"),
                  status: "pending",
                  type: "secret_request",
                  label: "Stripe API Key",
                  reason: "Need Stripe key",
                  secretStatus: "pending",
                },
              },
            },
            state,
          ),
        );

        // Completed assistant_message IS forwarded.
        const reply = formatThreadEventForNarration(
          {
            sequence: 14,
            commandId: null,
            event: {
              id: "ev-14" as never,
              type: "turn-item.updated",
              threadId,
              occurredAt: now,
              payload: {
                ...baseItem,
                id: TurnItemId.make("item-reply"),
                status: "completed",
                type: "assistant_message",
                messageId: MessageId.make("msg-reply"),
                text: "All unit tests passed.",
                streaming: false,
              },
            },
          },
          state,
        );
        assert.include(reply ?? "", "All unit tests passed.");

        // Pending approval_request IS forwarded with chat-tap warning.
        const approval = formatThreadEventForNarration(
          {
            sequence: 15,
            commandId: null,
            event: {
              id: "ev-15" as never,
              type: "turn-item.updated",
              threadId,
              occurredAt: now,
              payload: {
                ...baseItem,
                id: TurnItemId.make("item-appr"),
                status: "pending",
                type: "approval_request",
                requestId: RuntimeRequestId.make("req-appr"),
                requestKind: "command",
                prompt: "Deploy to production",
              },
            },
          },
          state,
        );
        assert.include(approval ?? "", "do NOT approve over voice");
        assert.include(approval ?? "", "Deploy to production");
      }),
  );

  it.live(
    "fails closed on admission session read error, revokes during upstream setup without 0s receipt, fails closed on revocation watcher error, and releases slot on socket.writer failure",
    () =>
      Effect.gen(function* () {
        // 1. consumeAdmissionToken fails closed when sessions.listActive() fails and releases slot.
        let failListActive = true;
        const h1 = yield* makeHarness({
          wrapSessionStore: (base) => ({
            ...base,
            listActive: () =>
              failListActive
                ? Effect.fail(new Error("simulated sqlite read failure") as never)
                : base.listActive(),
          }),
        });
        const session1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "fail-closed");
        const thread1 = ThreadId.make("thread-fail-closed-admission");
        yield* h1.createThread({ threadId: thread1, prismRole: "promachos" });
        const start1 = yield* h1.voice.startVoiceCall(session1, { threadId: thread1 });
        const status1 = yield* expectWsUpgradeRejected(
          `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start1.token)}`,
        );
        assert.equal(status1, 401);
        assert.equal(h1.fakeGemini.connectionCount(), 0);

        // Slot was released after admission failure, so a new call starts cleanly.
        failListActive = false;
        const start1Retry = yield* h1.voice.startVoiceCall(session1, { threadId: thread1 });
        assert.notEqual(start1Retry.callId, start1.callId);
        yield* h1.voice.releaseSlot(start1Retry.callId);

        // 2. Session revoked DURING upstream setup aborts setup, closes transports, releases slot, and emits NO 0s receipt.
        const holdSetup = createAsyncGate();
        const h2 = yield* makeHarness({
          holdSetupCompleteOnConnection: () => holdSetup,
        });
        const session2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "revoke-mid-setup");
        const thread2 = ThreadId.make("thread-revoke-during-setup");
        yield* h2.createThread({ threadId: thread2, prismRole: "promachos" });
        const start2 = yield* h2.voice.startVoiceCall(session2, { threadId: thread2 });
        const client2 = yield* connectClientVoiceWs(
          `${h2.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start2.token)}`,
        );
        const upstream2 = yield* h2.fakeGemini.nextConnection;
        yield* Deferred.await(upstream2.setupDeferred);

        // Revoke BEFORE setupComplete is sent.
        yield* h2.sessions.revoke(session2.sessionId);
        const closed2 = yield* Deferred.await(client2.closed);
        assert.equal(closed2.code, 1008);
        yield* Deferred.await(upstream2.closed);
        holdSetup.release();

        // Slot is released and NO 0s receipt was emitted.
        const freshSession2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "after-setup");
        const afterRevokeStart = yield* h2.voice.startVoiceCall(freshSession2, {
          threadId: thread2,
        });
        assert.notEqual(afterRevokeStart.callId, start2.callId);
        yield* h2.voice.releaseSlot(afterRevokeStart.callId);
        const notices2 = (yield* h2.projections.getThreadRecords(thread2, [
          "turnItems",
        ])).turnItems.filter(
          (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
        );
        assert.equal(notices2.length, 0);

        // 3. Revocation watcher error fails closed and terminates active call.
        const watcherFailGate = yield* Deferred.make<void>();
        const h3 = yield* makeHarness({
          wrapSessionStore: (base) => ({
            ...base,
            awaitInvalidation: () =>
              Deferred.await(watcherFailGate).pipe(
                Effect.andThen(Effect.fail(new Error("watcher crashed") as never)),
              ),
          }),
        });
        const session3 = yield* h3.issueAuthSession(AuthStandardClientScopes, "watcher-err");
        const thread3 = ThreadId.make("thread-watcher-err");
        yield* h3.createThread({ threadId: thread3, prismRole: "promachos" });
        const start3 = yield* h3.voice.startVoiceCall(session3, { threadId: thread3 });
        const client3 = yield* connectClientVoiceWs(
          `${h3.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start3.token)}`,
        );
        const upstream3 = yield* h3.fakeGemini.nextConnection;
        yield* Deferred.await(upstream3.setupDeferred);
        yield* takeMatchingFrame(client3.jsonFrames, (frame) => frame.type === "ready");

        yield* Deferred.succeed(watcherFailGate, undefined);
        const closed3 = yield* Deferred.await(client3.closed);
        assert.equal(closed3.code, 1008);
        yield* Deferred.await(upstream3.closed);

        // 4. Failing socket.writer releases claimed slot unconditionally.
        const start4 = yield* h3.voice.startVoiceCall(session3, { threadId: thread3 });
        const claimed4 = yield* h3.voice.consumeAdmissionToken({
          token: start4.token,
          callId: start4.callId,
          threadId: thread3,
        });
        assert.isNotNull(claimed4);
        const brokenSocket = {
          writer: Effect.die("writer acquisition failed"),
          reader: Effect.die("reader acquisition failed"),
        } as unknown as Socket.Socket;
        const exit4 = yield* Effect.exit(h3.voice.runVoiceSocket(brokenSocket, claimed4!));
        assert.isTrue(Exit.isFailure(exit4));
        const start4After = yield* h3.voice.startVoiceCall(session3, { threadId: thread3 });
        assert.notEqual(start4After.callId, start4.callId);
        yield* h3.voice.releaseSlot(start4After.callId);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "enforces payload-dependent command authorization for voice tools on narrow-scope sessions",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        // Narrow session has orchestration read + operate, but lacks providers:manage.
        const narrowSession = yield* h.issueAuthSession(
          [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
          "narrow-voice-client",
        );
        const threadId = ThreadId.make("thread-narrow-auth");
        yield* h.createThread({ threadId, prismRole: "promachos" });

        const started = yield* h.voice.startVoiceCall(narrowSession, { threadId });
        const client = yield* connectClientVoiceWs(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`,
        );
        const conn = yield* h.fakeGemini.nextConnection;
        yield* Deferred.await(conn.setupDeferred);
        yield* takeMatchingFrame(client.jsonFrames, (frame) => frame.type === "ready");

        // /logout requires providers:manage via requiredScopesForRpcCall -> MUST be refused!
        yield* conn.sendJson({
          toolCall: {
            functionCalls: [{ id: "tc-logout", name: "send_message", args: { text: "/logout" } }],
          },
        });
        const logoutRespMsg = yield* takeMatchingInboxMessage(
          conn.messages,
          (msg) => "toolResponse" in msg,
        );
        const logoutResp = (
          logoutRespMsg.toolResponse as {
            functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
          }
        ).functionResponses[0]!;
        assert.equal(logoutResp.id, "tc-logout");
        assert.equal(logoutResp.response.status, "refused");
        assert.equal(logoutResp.response.reason, "insufficient_scope");
        assert.equal(logoutResp.response.requiredScope, "providers:manage");

        // Verify no run was created by the refused /logout command.
        const runsBeforeNormal = (yield* h.projections.getThreadRecords(threadId, ["runs"])).runs;
        assert.equal(runsBeforeNormal.length, 0);

        // Normal message within orchestration:operate succeeds cleanly.
        yield* conn.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-normal", name: "send_message", args: { text: "Check git status." } },
            ],
          },
        });
        const normalRespMsg = yield* takeMatchingInboxMessage(
          conn.messages,
          (msg) => "toolResponse" in msg,
        );
        const normalResp = (
          normalRespMsg.toolResponse as {
            functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
          }
        ).functionResponses[0]!;
        assert.equal(normalResp.id, "tc-normal");
        assert.equal(normalResp.response.status, "accepted");

        yield* client.sendJson({ type: "hangup" });
        yield* Deferred.await(client.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "preserves receipt durability on store.createCall failure and eventSink.write failure without falsely claiming finalized receipt",
    () =>
      Effect.gen(function* () {
        // 1. Failing store.createCall aborts cleanly with store_error, never connects Gemini, releases slot.
        const hCreateFail = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            createCall: () =>
              Effect.fail(
                new PromachosVoiceStore.PromachosVoiceStoreError({
                  operation: "createCall",
                  cause: new Error("disk full"),
                }),
              ),
          }),
        });
        const sessionA = yield* hCreateFail.issueAuthSession(AuthStandardClientScopes, "store-err");
        const threadA = ThreadId.make("thread-create-call-fail");
        yield* hCreateFail.createThread({ threadId: threadA, prismRole: "promachos" });
        const startA = yield* hCreateFail.voice.startVoiceCall(sessionA, { threadId: threadA });
        const clientA = yield* connectClientVoiceWs(
          `${hCreateFail.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startA.token)}`,
        );
        const errFrame = yield* takeMatchingFrame(
          clientA.jsonFrames,
          (frame) => frame.type === "error",
        );
        assert.equal(errFrame.code, "store_error");
        assert.equal(errFrame.fatal, true);
        yield* Deferred.await(clientA.closed);
        assert.equal(hCreateFail.fakeGemini.connectionCount(), 0);
        // Slot is free after createCall failure.
        const startARetry = yield* hCreateFail.voice.startVoiceCall(sessionA, {
          threadId: threadA,
        });
        assert.notEqual(startARetry.callId, startA.callId);
        yield* hCreateFail.voice.releaseSlot(startARetry.callId);

        // 2. Failing eventSink.write on receipt keeps SQLite row in receipt_pending (retryable)
        //    and omits receiptTurnItemId from ended frame.
        const hReceiptFail = yield* makeHarness({
          wrapEventSink: (base) => ({
            ...base,
            write: (input) =>
              input.commandId && String(input.commandId).startsWith("promachos-voice:receipt:")
                ? Effect.fail(new Error("simulated eventSink write failure") as never)
                : base.write(input),
          }),
        });
        const sessionB = yield* hReceiptFail.issueAuthSession(
          AuthStandardClientScopes,
          "receipt-err",
        );
        const threadB = ThreadId.make("thread-receipt-fail");
        yield* hReceiptFail.createThread({ threadId: threadB, prismRole: "promachos" });
        const startB = yield* hReceiptFail.voice.startVoiceCall(sessionB, { threadId: threadB });
        const clientB = yield* connectClientVoiceWs(
          `${hReceiptFail.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startB.token)}`,
        );
        const connB = yield* hReceiptFail.fakeGemini.nextConnection;
        yield* Deferred.await(connB.setupDeferred);
        yield* takeMatchingFrame(clientB.jsonFrames, (frame) => frame.type === "ready");
        yield* connB.sendJson({
          serverContent: {
            inputTranscription: { text: "Important spoken decision.", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientB.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientB.sendJson({ type: "hangup" });
        const endedB = yield* takeMatchingFrame(
          clientB.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.isUndefined(endedB.receiptTurnItemId);
        yield* Deferred.await(clientB.closed);

        const pendingRow = yield* hReceiptFail.voiceStore.getCall(threadB, startB.callId);
        assert.isTrue(Option.isSome(pendingRow));
        if (Option.isSome(pendingRow)) {
          assert.equal(pendingRow.value.status, "receipt_pending");
          assert.equal(pendingRow.value.entries.length, 1);
          assert.include(pendingRow.value.entries[0]!.text, "Important spoken decision.");
        }

        // Durable retry can still transition receipt_pending -> finalized!
        const retried = yield* hReceiptFail.voiceStore.finalizeCall({
          callId: startB.callId,
          title: "Sprint planning check-in",
          endedAt: IsoDateTime.make("2026-12-09T12:05:00.000Z"),
          durationSeconds: 10,
          endReason: "hangup",
          afterRunOrdinal: 0,
          receiptTurnItemId: TurnItemId.make(`voice-call:${startB.callId}`),
          entries: Option.isSome(pendingRow) ? pendingRow.value.entries : [],
        });
        assert.isTrue(retried);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "handles GoAway when conn0 closes before conn1 setupComplete, refuses unresumed mid-call settings reconnect, and rebuilds systemInstruction with new language",
    () =>
      Effect.gen(function* () {
        const holdConn1Setup = createAsyncGate();
        const h = yield* makeHarness({
          holdSetupCompleteOnConnection: (idx) => (idx === 1 ? holdConn1Setup : null),
        });
        const session = yield* h.issueAuthSession(AuthStandardClientScopes, "goaway-user");
        const threadId = ThreadId.make("thread-goaway-settings");
        yield* h.createThread({ threadId, prismRole: "promachos" });

        const started = yield* h.voice.startVoiceCall(session, {
          threadId,
          voice: "Kore",
          language: "en-US",
        });
        const client = yield* connectClientVoiceWs(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`,
        );
        const conn0 = yield* h.fakeGemini.nextConnection;
        const setup0 = (yield* Deferred.await(conn0.setupDeferred)).setup as Record<
          string,
          unknown
        >;
        const sys0 = (setup0.systemInstruction as { parts: Array<{ text: string }> }).parts[0]!
          .text;
        assert.include(sys0, "Preferred spoken language: en-US.");
        yield* takeMatchingFrame(client.jsonFrames, (frame) => frame.type === "ready");

        // 1. Mid-call settings update BEFORE any resumption handle arrives MUST NOT open a fresh session.
        yield* client.sendJson({
          type: "update_settings",
          voice: "Fenrir",
          language: "pl-PL",
          speed: 1.4,
        });
        const unresumedSettings = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "settings_applied",
        );
        assert.equal(unresumedSettings.appliedImmediately, false);
        assert.equal(unresumedSettings.voice, "Kore");
        assert.equal(unresumedSettings.language, "en-US");
        assert.equal(unresumedSettings.speed, 1.4);
        assert.equal(h.fakeGemini.connectionCount(), 1);

        // 2. GoAway where conn0 closes IMMEDIATELY before conn1 finishes setupComplete!
        yield* conn0.sendJson({
          sessionResumptionUpdate: { newHandle: "handle-v1", resumable: true },
        });
        yield* conn0.sendJson({ goAway: { timeLeft: "0s" } });
        const conn1 = yield* h.fakeGemini.nextConnection;
        yield* Deferred.await(conn1.setupDeferred);
        // Close conn0 while conn1 is STILL waiting on holdConn1Setup!
        yield* conn0.close(1001, "going away now");
        yield* Deferred.await(conn0.closed);
        // Now complete conn1 setup -> call stays alive!
        holdConn1Setup.release();
        yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "state" && frame.state === "listening",
        );

        // Verify audio still relays cleanly on conn1.
        const pcmAfterGoAway = new Uint8Array([31, 32, 33, 34]);
        yield* client.sendBinary(pcmAfterGoAway);
        const audioMsg1 = yield* takeMatchingInboxMessage(
          conn1.messages,
          (msg) => "realtimeInput" in msg,
        );
        assert.deepEqual(
          Uint8Array.from(
            Buffer.from(
              (audioMsg1.realtimeInput as { audio: { data: string } }).audio.data,
              "base64",
            ),
          ),
          pcmAfterGoAway,
        );

        // 3. Language switch between two explicit languages ("en-US" -> "pl-PL") with resumption handle
        //    rebuilds systemInstruction with the NEW language ("pl-PL").
        yield* conn1.sendJson({
          sessionResumptionUpdate: { newHandle: "handle-v2", resumable: true },
        });
        yield* client.sendJson({ type: "update_settings", language: "pl-PL" });
        const conn2 = yield* h.fakeGemini.nextConnection;
        const setup2 = (yield* Deferred.await(conn2.setupDeferred)).setup as Record<
          string,
          unknown
        >;
        const sys2 = (setup2.systemInstruction as { parts: Array<{ text: string }> }).parts[0]!
          .text;
        assert.include(sys2, "Preferred spoken language: pl-PL.");
        assert.notInclude(sys2, "Preferred spoken language: en-US.");
        const appliedLang = yield* takeMatchingFrame(
          client.jsonFrames,
          (frame) => frame.type === "settings_applied",
        );
        assert.equal(appliedLang.appliedImmediately, true);
        assert.equal(appliedLang.language, "pl-PL");

        yield* client.sendJson({ type: "hangup" });
        yield* Deferred.await(client.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "respects started fresh-context boundaries during call finalization (ignoring queued /clear) and in get_status",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const session = yield* h.issueAuthSession(AuthStandardClientScopes, "boundary-user");
        const threadId = ThreadId.make("thread-boundary-check");
        yield* h.createThread({ threadId, prismRole: "promachos" });

        const nowUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 13, 0, 0));
        const run1Id = RunId.make("run-pre-clear-1");
        const run2Id = RunId.make("run-queued-clear-2");
        const ptId = ProviderThreadId.make("pt-boundary-1");

        // Seed started run 1 (completed with an assistant reply) AND a QUEUED freshContext run 2.
        yield* h.eventSink.write({
          events: [
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("bnd:run1"),
              }),
              type: "run.created",
              threadId,
              runId: run1Id,
              occurredAt: nowUtc,
              payload: {
                id: run1Id,
                threadId,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-bnd-1"),
                modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ptId,
                rootNodeId: NodeId.make("node-bnd-1"),
                activeAttemptId: null,
                requestedAt: nowUtc,
                startedAt: nowUtc,
                completedAt: nowUtc,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("bnd:reply1"),
              }),
              type: "turn-item.updated",
              threadId,
              runId: run1Id,
              occurredAt: nowUtc,
              payload: {
                id: TurnItemId.make("item-bnd-reply-1"),
                threadId,
                runId: run1Id,
                nodeId: NodeId.make("node-bnd-1"),
                providerThreadId: ptId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 1,
                status: "completed",
                title: null,
                startedAt: nowUtc,
                completedAt: nowUtc,
                updatedAt: nowUtc,
                type: "assistant_message",
                messageId: MessageId.make("msg-bnd-reply-1"),
                text: "Pre-clear secret assistant reply",
                streaming: false,
              },
            },
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("bnd:queued-clear"),
              }),
              type: "run.created",
              threadId,
              runId: run2Id,
              occurredAt: nowUtc,
              payload: {
                id: run2Id,
                threadId,
                ordinal: 2,
                status: "queued",
                freshContext: true,
                userMessageId: MessageId.make("msg-bnd-2"),
                modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ptId,
                rootNodeId: null,
                activeAttemptId: null,
                requestedAt: nowUtc,
                startedAt: null,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });

        // Complete a voice call while run 2 is STILL queued -> must record afterRunOrdinal=1 (NOT 2!).
        const started1 = yield* h.voice.startVoiceCall(session, { threadId });
        const client1 = yield* connectClientVoiceWs(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started1.token)}`,
        );
        const conn1 = yield* h.fakeGemini.nextConnection;
        yield* Deferred.await(conn1.setupDeferred);
        yield* takeMatchingFrame(client1.jsonFrames, (frame) => frame.type === "ready");
        yield* conn1.sendJson({
          serverContent: {
            inputTranscription: { text: "Pre-clear spoken secret", finished: true },
          },
        });
        yield* takeMatchingFrame(
          client1.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* client1.sendJson({ type: "hangup" });
        yield* takeMatchingFrame(client1.jsonFrames, (frame) => frame.type === "ended");
        yield* Deferred.await(client1.closed);

        // Now start and complete the freshContext run 2!
        yield* h.eventSink.write({
          events: [
            {
              id: yield* h.ids.allocate.event({
                threadId,
                commandId: CommandId.make("bnd:start-clear"),
              }),
              type: "run.updated",
              threadId,
              runId: run2Id,
              occurredAt: nowUtc,
              payload: {
                id: run2Id,
                threadId,
                ordinal: 2,
                status: "completed",
                freshContext: true,
                userMessageId: MessageId.make("msg-bnd-2"),
                modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ptId,
                rootNodeId: NodeId.make("node-bnd-2"),
                activeAttemptId: null,
                requestedAt: nowUtc,
                startedAt: nowUtc,
                completedAt: nowUtc,
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });

        // Pre-clear voice call MUST be excluded after run 2 started!
        const unseenAfterClear = yield* h.voiceStore.listUnseenForProvider({
          threadId,
          providerThreadId: ProviderThreadId.make("pt-after-clear"),
          nativeThreadId: "native-after-clear",
        });
        assert.equal(unseenAfterClear.entries.length, 0);

        // Start a second call after /clear and invoke get_status -> MUST NOT return pre-clear assistant reply!
        const started2 = yield* h.voice.startVoiceCall(session, { threadId });
        const client2 = yield* connectClientVoiceWs(
          `${h.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started2.token)}`,
        );
        const conn2 = yield* h.fakeGemini.nextConnection;
        yield* Deferred.await(conn2.setupDeferred);
        yield* takeMatchingFrame(client2.jsonFrames, (frame) => frame.type === "ready");

        yield* conn2.sendJson({
          toolCall: {
            functionCalls: [{ id: "tc-status-post-clear", name: "get_status", args: {} }],
          },
        });
        const statusMsg = yield* takeMatchingInboxMessage(
          conn2.messages,
          (msg) => "toolResponse" in msg,
        );
        const statusResp = (
          statusMsg.toolResponse as {
            functionResponses: Array<{ id: string; response: Record<string, unknown> }>;
          }
        ).functionResponses[0]!;
        assert.equal(statusResp.id, "tc-status-post-clear");
        assert.isNull(statusResp.response.latestAssistantMessage);

        yield* client2.sendJson({ type: "hangup" });
        yield* Deferred.await(client2.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "reserves slot before draft materialization (zero orphan threads on busy), uses Prism Promachos selection, and sanitizes upstream credential markers from errors",
    () =>
      Effect.gen(function* () {
        const prismModelSelection = {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4-promachos-prism",
        } as const;
        const syntheticSecret = "AIzaSySyntheticLeakToken999";

        // 1. Prism selection on draft materialization + zero orphan threads on busy contention.
        const h1 = yield* makeHarness({
          prismService: {
            resolve: () =>
              Effect.succeed({
                modelSelection: prismModelSelection,
              } as never),
          } as unknown as Prism.PrismService["Service"],
          providerRegistry: {} as ProviderRegistry.ProviderRegistry["Service"],
        });
        const session = yield* h1.issueAuthSession(AuthStandardClientScopes, "prism-draft");
        const started = yield* h1.voice.startVoiceCall(session, {
          materializeDraft: {
            commandId: CommandId.make("draft-prism-1"),
            title: "Prism Promachos call",
          },
        });

        const createdThread = yield* h1.projections.getThread(started.threadId);
        assert.equal(createdThread.modelSelection.model, "gpt-5.4-promachos-prism");

        const threadCountBeforeBusy = yield* h1.projections.countThreads();
        const busyDraft = yield* h1.voice
          .startVoiceCall(session, {
            materializeDraft: {
              commandId: CommandId.make("draft-busy-orphan"),
              title: "Must not create orphan",
            },
          })
          .pipe(Effect.result);
        assert.equal(busyDraft._tag, "Failure");
        if (busyDraft._tag === "Failure") {
          assert.equal(busyDraft.failure.code, "busy");
        }
        const threadCountAfterBusy = yield* h1.projections.countThreads();
        assert.equal(threadCountAfterBusy, threadCountBeforeBusy);

        const client = yield* connectClientVoiceWs(
          `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(started.token)}`,
        );
        const conn = yield* h1.fakeGemini.nextConnection;
        yield* Deferred.await(conn.setupDeferred);
        yield* takeMatchingFrame(client.jsonFrames, (frame) => frame.type === "ready");

        yield* conn.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-first-msg", name: "send_message", args: { text: "Start release check." } },
            ],
          },
        });
        yield* takeMatchingInboxMessage(conn.messages, (msg) => "toolResponse" in msg);
        const itemsAfterFirst = (yield* h1.projections.getThreadRecords(started.threadId, [
          "turnItems",
        ])).turnItems;
        const firstUserMsg = itemsAfterFirst.find((item) => item.type === "user_message");
        assert.isDefined(firstUserMsg);
        if (firstUserMsg?.type === "user_message") {
          assert.include(firstUserMsg.text, "Start release check.");
        }
        yield* client.sendJson({ type: "hangup" });
        yield* Deferred.await(client.closed);

        // 2. Upstream close reason containing a synthetic credential marker NEVER leaks to client frames.
        const h2 = yield* makeHarness({
          rejectSetupOnConnection: () => ({
            code: 1008,
            reason: `invalid key ${syntheticSecret} rejected`,
          }),
        });
        const session2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "sanitize-err");
        const thread2 = ThreadId.make("thread-sanitize-err");
        yield* h2.createThread({ threadId: thread2, prismRole: "promachos" });
        const start2 = yield* h2.voice.startVoiceCall(session2, { threadId: thread2 });
        const client2 = yield* connectClientVoiceWs(
          `${h2.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start2.token)}`,
        );
        const errFrame2 = yield* takeMatchingFrame(
          client2.jsonFrames,
          (frame) => frame.type === "error",
        );
        assert.notInclude(String(errFrame2.message), syntheticSecret);
        assert.notInclude(String(errFrame2.message), TEST_GEMINI_API_KEY);
        const closed2 = yield* Deferred.await(client2.closed);
        assert.notInclude(closed2.reason, syntheticSecret);
        assert.notInclude(h2.capturedLogs.join("\n"), syntheticSecret);
        assert.isFalse(
          Redacted.value(Redacted.make(String(errFrame2.message))).includes(syntheticSecret),
        );
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "recovers pending voice receipts through production startup after reopening SQLite and emits exactly one visible chat receipt",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-restart-" });
        const dbPath = pathSvc.join(tmpDir, "chromeria-v2.sqlite");
        const threadId = ThreadId.make("thread-restart-recovery");
        let savedCallId: PromachosVoiceCallId;

        // 1. First process run: receipt eventSink.write fails -> row stays receipt_pending, 0 chat receipts.
        {
          const scope1 = yield* Scope.make();
          const h1 = yield* makeHarness({
            databasePath: dbPath,
            wrapEventSink: (base) => ({
              ...base,
              write: (input) =>
                input.commandId && String(input.commandId).startsWith("promachos-voice:receipt:")
                  ? Effect.fail(new Error("transient event sink outage") as never)
                  : base.write(input),
            }),
          }).pipe(Scope.provide(scope1));

          const session1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "restart-user");
          yield* h1.createThread({ threadId, prismRole: "promachos" });
          const start1 = yield* h1.voice.startVoiceCall(session1, { threadId });
          savedCallId = start1.callId;
          const client1 = yield* connectClientVoiceWs(
            `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start1.token)}`,
          ).pipe(Scope.provide(scope1));
          const conn1 = yield* h1.fakeGemini.nextConnection;
          yield* Deferred.await(conn1.setupDeferred);
          yield* takeMatchingFrame(client1.jsonFrames, (frame) => frame.type === "ready");
          yield* conn1.sendJson({
            serverContent: {
              inputTranscription: {
                text: "Saved spoken fact before server restart.",
                finished: true,
              },
            },
          });
          yield* takeMatchingFrame(
            client1.jsonFrames,
            (frame) => frame.type === "transcript" && frame.final === true,
          );
          yield* client1.sendJson({ type: "hangup" });
          const ended1 = yield* takeMatchingFrame(
            client1.jsonFrames,
            (frame) => frame.type === "ended",
          );
          assert.isUndefined(ended1.receiptTurnItemId);
          yield* Deferred.await(client1.closed);

          const beforeRestartRow = yield* h1.voiceStore.getCall(threadId, savedCallId);
          assert.isTrue(Option.isSome(beforeRestartRow));
          if (Option.isSome(beforeRestartRow)) {
            assert.equal(beforeRestartRow.value.status, "receipt_pending");
          }
          const receiptsBeforeRestart = (yield* h1.projections.getThreadRecords(threadId, [
            "turnItems",
          ])).turnItems.filter(
            (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
          );
          assert.equal(receiptsBeforeRestart.length, 0);
          yield* Scope.close(scope1, Exit.void);
        }

        // 2. Second process run against the SAME SQLite file: production PromachosVoiceService
        //    startup automatically recovers the pending receipt and emits EXACTLY ONE chat notice!
        {
          const scope2 = yield* Scope.make();
          const h2 = yield* makeHarness({
            databasePath: dbPath,
            seedProjects: false,
          }).pipe(Scope.provide(scope2));

          const session2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "restart-reader");
          const receiptsAfterRestart = (yield* h2.projections.getThreadRecords(threadId, [
            "turnItems",
          ])).turnItems.filter(
            (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
          );
          assert.equal(receiptsAfterRestart.length, 1);
          const recoveredNotice = receiptsAfterRestart[0]!;
          if (recoveredNotice.type === "system_notice") {
            assert.equal(recoveredNotice.voiceCallReceipt?.callId, savedCallId);
            assert.equal(recoveredNotice.voiceCallReceipt?.entryCount, 1);
          }

          const transcript = yield* h2.voice.getVoiceCallTranscript(session2, {
            threadId,
            callId: savedCallId,
          });
          assert.equal(transcript.status, "finalized");
          assert.equal(transcript.entries.length, 1);
          assert.include(transcript.entries[0]!.text, "Saved spoken fact before server restart.");

          // Idempotency: repeated recovery leaves receipt count at exactly 1.
          yield* h2.voice.recoverPendingReceipts(threadId);
          const receiptsAfterSecondPass = (yield* h2.projections.getThreadRecords(threadId, [
            "turnItems",
          ])).turnItems.filter(
            (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
          );
          assert.equal(receiptsAfterSecondPass.length, 1);
          yield* Scope.close(scope2, Exit.void);
        }

        // 3. Failure to persist markReceiptPending does not falsely claim a finalized receipt.
        const hMarkFail = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            markReceiptPending: () =>
              Effect.fail(
                new PromachosVoiceStore.PromachosVoiceStoreError({
                  operation: "markReceiptPending",
                  cause: new Error("sqlite busy"),
                }),
              ),
          }),
        });
        const session3 = yield* hMarkFail.issueAuthSession(AuthStandardClientScopes, "mark-fail");
        const thread3 = ThreadId.make("thread-mark-pending-fail");
        yield* hMarkFail.createThread({ threadId: thread3, prismRole: "promachos" });
        const start3 = yield* hMarkFail.voice.startVoiceCall(session3, { threadId: thread3 });
        const client3 = yield* connectClientVoiceWs(
          `${hMarkFail.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start3.token)}`,
        );
        const conn3 = yield* hMarkFail.fakeGemini.nextConnection;
        yield* Deferred.await(conn3.setupDeferred);
        yield* takeMatchingFrame(client3.jsonFrames, (frame) => frame.type === "ready");
        yield* client3.sendJson({ type: "hangup" });
        const ended3 = yield* takeMatchingFrame(
          client3.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.isUndefined(ended3.receiptTurnItemId);
        yield* Deferred.await(client3.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "releases admission slot on fiber interruption mid-listActive and closes replacement upstream sockets completing during teardown",
    () =>
      Effect.gen(function* () {
        // 1. Interruption during sessions.listActive() inside consumeAdmissionToken must NOT strand slot.
        const listActiveEntered = yield* Deferred.make<void>();
        const listActiveRelease = yield* Deferred.make<void>();
        let holdListActive = true;
        const h1 = yield* makeHarness({
          wrapSessionStore: (base) => ({
            ...base,
            listActive: () =>
              holdListActive
                ? Deferred.succeed(listActiveEntered, undefined).pipe(
                    Effect.andThen(Deferred.await(listActiveRelease)),
                    Effect.andThen(base.listActive()),
                  )
                : base.listActive(),
          }),
        });
        const session1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "interrupt-admit");
        const thread1 = ThreadId.make("thread-interrupt-admit");
        yield* h1.createThread({ threadId: thread1, prismRole: "promachos" });
        const start1 = yield* h1.voice.startVoiceCall(session1, { threadId: thread1 });

        const consumeFiber = yield* h1.voice
          .consumeAdmissionToken({
            token: start1.token,
            callId: start1.callId,
            threadId: thread1,
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(listActiveEntered);
        yield* Fiber.interrupt(consumeFiber);
        holdListActive = false;
        yield* Deferred.succeed(listActiveRelease, undefined);

        // A subsequent ordinary call MUST be admitted (not stuck in busy!).
        const nextStart = yield* h1.voice.startVoiceCall(session1, { threadId: thread1 });
        assert.notEqual(nextStart.callId, start1.callId);
        yield* h1.voice.releaseSlot(nextStart.callId);

        // 2. Replacement Gemini connection completing setup AFTER hangup begins during title generation
        //    must be closed immediately rather than leaking open.
        const holdConn1Setup = createAsyncGate();
        const titleStarted = yield* Deferred.make<void>();
        const titleBlocked = yield* Deferred.make<void>();
        const h2 = yield* makeHarness({
          holdSetupCompleteOnConnection: (idx) => (idx === 1 ? holdConn1Setup : null),
          configOverrides: {
            titleGenerator: () =>
              Deferred.succeed(titleStarted, undefined).pipe(
                Effect.andThen(Deferred.await(titleBlocked)),
                Effect.as("Teardown race title"),
              ),
          },
        });
        const session2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "teardown-race");
        const thread2 = ThreadId.make("thread-teardown-race");
        yield* h2.createThread({ threadId: thread2, prismRole: "promachos" });
        const start2 = yield* h2.voice.startVoiceCall(session2, { threadId: thread2 });
        const client2 = yield* connectClientVoiceWs(
          `${h2.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start2.token)}`,
        );
        const conn0 = yield* h2.fakeGemini.nextConnection;
        yield* Deferred.await(conn0.setupDeferred);
        yield* takeMatchingFrame(client2.jsonFrames, (frame) => frame.type === "ready");
        yield* conn0.sendJson({
          serverContent: {
            inputTranscription: { text: "Spoken text before race.", finished: true },
          },
        });
        yield* takeMatchingFrame(
          client2.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );

        // Trigger GoAway so conn1 opens and waits on holdConn1Setup.
        yield* conn0.sendJson({
          sessionResumptionUpdate: { newHandle: "handle-race", resumable: true },
        });
        yield* conn0.sendJson({ goAway: { timeLeft: "1s" } });
        const conn1 = yield* h2.fakeGemini.nextConnection;
        yield* Deferred.await(conn1.setupDeferred);

        // Hang up while conn1 handshake is still pending -> enters title generation.
        yield* client2.sendJson({ type: "hangup" });
        yield* Deferred.await(conn0.closed);
        yield* Deferred.await(titleStarted);

        // Complete conn1 handshake DURING teardown -> conn1 MUST close immediately!
        holdConn1Setup.release();
        yield* Deferred.await(conn1.closed);

        yield* Deferred.succeed(titleBlocked, undefined);
        yield* Deferred.await(client2.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "preserves spoken context on GoAway without resumptionHandle, supports Gemini 3.8 Live models, and accepts coding turns across calls",
    () =>
      Effect.gen(function* () {
        // 1. Unit check of buildGeminiLiveSetupPayload across gemini-4-live, standard gemini-3.8-live,
        //    and extended thinking gemini-3.8-live-thinking.
        const payload4 = buildGeminiLiveSetupPayload({
          model: "gemini-4-live",
          voice: "Puck",
          language: "auto",
          systemInstruction: "Test",
          tools: [],
          resumptionHandle: null,
        }).setup as { generationConfig: Record<string, unknown> };
        assert.deepEqual(payload4.generationConfig.thinkingConfig, { thinkingLevel: "MEDIUM" });

        for (const model38 of [
          "gemini-3.8-live",
          "gemini-3.8-live-thinking",
          "gemini-3.8-pro-live",
        ]) {
          const payload38 = buildGeminiLiveSetupPayload({
            model: model38,
            voice: "Puck",
            language: "auto",
            systemInstruction: "Test",
            tools: [],
            resumptionHandle: null,
          }).setup as { generationConfig: Record<string, unknown> };
          assert.isUndefined(payload38.generationConfig.thinkingConfig);
        }

        // 2. End-to-end handshake for standard and extended Gemini 3.8 Live models against strict fake Gemini.
        const hModels = yield* makeHarness();
        const sessionM = yield* hModels.issueAuthSession(AuthStandardClientScopes, "model-38");
        const threadM = ThreadId.make("thread-model-38");
        yield* hModels.createThread({ threadId: threadM, prismRole: "promachos" });
        for (const modelId of ["gemini-3.8-live", "gemini-3.8-live-thinking"]) {
          const startedM = yield* hModels.voice.startVoiceCall(sessionM, {
            threadId: threadM,
            model: modelId,
          });
          const clientM = yield* connectClientVoiceWs(
            `${hModels.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startedM.token)}`,
          );
          const connM = yield* hModels.fakeGemini.nextConnection;
          const setupM = (yield* Deferred.await(connM.setupDeferred)).setup as {
            model: string;
            generationConfig: Record<string, unknown>;
          };
          assert.equal(setupM.model, `models/${modelId}`);
          assert.isUndefined(setupM.generationConfig.thinkingConfig);
          yield* takeMatchingFrame(clientM.jsonFrames, (frame) => frame.type === "ready");
          yield* clientM.sendJson({ type: "hangup" });
          yield* Deferred.await(clientM.closed);
        }

        // 3. GoAway with NO prior sessionResumptionUpdate handle preserves current call spoken
        //    turns in systemInstruction and reports explicit reconnection detail to the client.
        const startedNoHandle = yield* hModels.voice.startVoiceCall(sessionM, {
          threadId: threadM,
        });
        const clientNH = yield* connectClientVoiceWs(
          `${hModels.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startedNoHandle.token)}`,
        );
        const connNH0 = yield* hModels.fakeGemini.nextConnection;
        yield* Deferred.await(connNH0.setupDeferred);
        yield* takeMatchingFrame(clientNH.jsonFrames, (frame) => frame.type === "ready");

        yield* connNH0.sendJson({
          serverContent: {
            inputTranscription: { text: "Remember codename Zephyr for launch.", finished: true },
            outputTranscription: { text: "Noted, codename Zephyr.", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientNH.jsonFrames,
          (frame) =>
            frame.type === "transcript" && frame.speaker === "assistant" && frame.final === true,
        );

        // Send GoAway WITHOUT any sessionResumptionUpdate!
        yield* connNH0.sendJson({ goAway: { timeLeft: "2s" } });
        const connNH1 = yield* hModels.fakeGemini.nextConnection;
        const setupNH1 = (yield* Deferred.await(connNH1.setupDeferred)).setup as {
          sessionResumption: Record<string, unknown>;
          systemInstruction: { parts: Array<{ text: string }> };
        };
        assert.deepEqual(setupNH1.sessionResumption, {});
        assert.include(setupNH1.systemInstruction.parts[0]!.text, "Current Voice Call So Far");
        assert.include(
          setupNH1.systemInstruction.parts[0]!.text,
          "Remember codename Zephyr for launch.",
        );
        assert.include(setupNH1.systemInstruction.parts[0]!.text, "Noted, codename Zephyr.");

        const resumedState = yield* takeMatchingFrame(
          clientNH.jsonFrames,
          (frame) =>
            frame.type === "state" &&
            frame.state === "listening" &&
            typeof frame.detail === "string",
        );
        assert.include(String(resumedState.detail), "without session handle");
        yield* clientNH.sendJson({ type: "hangup" });
        yield* Deferred.await(clientNH.closed);

        const reconnected = yield* makeHarness({
          prismService: {
            resolve: () =>
              Effect.succeed({
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4-promachos-kit",
                },
              } as never),
          } as unknown as Prism.PrismService["Service"],
          providerRegistry: {} as ProviderRegistry.ProviderRegistry["Service"],
        });
        const sessionK = yield* reconnected.issueAuthSession(AuthStandardClientScopes, "two-call");

        // Call 1: materialize draft, hang up WITHOUT sending any coding message.
        const call1 = yield* reconnected.voice.startVoiceCall(sessionK, {
          materializeDraft: {
            commandId: CommandId.make("draft-two-call"),
            title: "Two-call thread",
          },
        });
        const clientK1 = yield* connectClientVoiceWs(
          `${reconnected.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(call1.token)}`,
        );
        const connK1 = yield* reconnected.fakeGemini.nextConnection;
        yield* Deferred.await(connK1.setupDeferred);
        yield* takeMatchingFrame(clientK1.jsonFrames, (frame) => frame.type === "ready");
        yield* clientK1.sendJson({ type: "hangup" });
        yield* Deferred.await(clientK1.closed);

        const call2 = yield* reconnected.voice.startVoiceCall(sessionK, {
          threadId: call1.threadId,
        });
        const clientK2 = yield* connectClientVoiceWs(
          `${reconnected.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(call2.token)}`,
        );
        const connK2 = yield* reconnected.fakeGemini.nextConnection;
        yield* Deferred.await(connK2.setupDeferred);
        yield* takeMatchingFrame(clientK2.jsonFrames, (frame) => frame.type === "ready");

        yield* connK2.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-k2-1", name: "send_message", args: { text: "First coding message." } },
            ],
          },
        });
        yield* takeMatchingInboxMessage(connK2.messages, (msg) => "toolResponse" in msg);

        yield* connK2.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-k2-2", name: "send_message", args: { text: "Second coding message." } },
            ],
          },
        });
        yield* takeMatchingInboxMessage(connK2.messages, (msg) => "toolResponse" in msg);

        const recordsAfterCall2 = yield* reconnected.projections.getThreadRecords(call1.threadId, [
          "messages",
        ]);
        const userMessages = recordsAfterCall2.messages.filter((msg) => msg.role === "user");
        assert.equal(userMessages.length, 2);
        assert.include(userMessages[0]!.text, "First coding message.");
        assert.include(userMessages[1]!.text, "Second coding message.");

        yield* clientK2.sendJson({ type: "hangup" });
        yield* Deferred.await(clientK2.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "recovers orphaned active calls on restart during title generation and after transient markReceiptPending SQLite busy, delivering speech to provider continuity",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-orphan-active-" });
        const dbPath = pathSvc.join(tmpDir, "voice-orphan.sqlite");
        const threadId = ThreadId.make("thread-orphan-title-crash");

        // (a) Simulate process crash while title generation is in flight: call stays `active`
        // with became_ready = 1 and checkpointed spoken entries.
        const titleEntered = yield* Deferred.make<void>();
        const titleHold = yield* Deferred.make<void>();
        const scope1 = yield* Scope.make();
        let crashedCallId: PromachosVoiceCallId;
        let neverReadyCallId: PromachosVoiceCallId;
        {
          const h1 = yield* makeHarness({
            databasePath: dbPath,
            configOverrides: {
              titleGenerator: () =>
                Deferred.succeed(titleEntered, undefined).pipe(
                  Effect.andThen(Deferred.await(titleHold)),
                  Effect.as("Should never finish"),
                ),
            },
          }).pipe(Scope.provide(scope1));
          const session1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "orphan-crash");
          yield* h1.createThread({ threadId, prismRole: "promachos" });

          // Also seed an orphaned active row that NEVER became ready and has zero entries.
          neverReadyCallId = PromachosVoiceCallId.make("voice:never-ready-orphan");
          yield* h1.voiceStore.createCall({
            callId: neverReadyCallId,
            threadId,
            model: DEFAULT_PROMACHOS_VOICE_MODEL,
            voice: DEFAULT_PROMACHOS_VOICE_NAME,
            language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
            startedAt: IsoDateTime.make("2026-12-09T19:00:00.000Z"),
            afterRunOrdinal: 0,
          });

          const start1 = yield* h1.voice.startVoiceCall(session1, { threadId });
          crashedCallId = start1.callId;
          const client1 = yield* connectClientVoiceWs(
            `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(start1.token)}`,
          ).pipe(Scope.provide(scope1));
          const conn1 = yield* h1.fakeGemini.nextConnection;
          yield* Deferred.await(conn1.setupDeferred);
          yield* takeMatchingFrame(client1.jsonFrames, (frame) => frame.type === "ready");

          yield* conn1.sendJson({
            serverContent: {
              inputTranscription: {
                text: "Remember release token ORPHAN_TITLE_CRASH_FACT.",
                finished: true,
              },
            },
          });
          yield* takeMatchingFrame(
            client1.jsonFrames,
            (frame) => frame.type === "transcript" && frame.final === true,
          );

          // Trigger hangup and wait until finalizeOnce blocks inside title generation.
          yield* client1.sendJson({ type: "hangup" });
          yield* Deferred.await(titleEntered);

          // Abruptly close server scope while title generation is still blocked.
          yield* Scope.close(scope1, Exit.void);
        }

        // Reopen SQLite in a fresh server scope: startup recovery MUST finalize the orphaned
        // active call with one visible receipt AND expose its speech to provider continuity,
        // while closing the never-ready 0-entry orphan WITHOUT emitting a 0s receipt.
        const scope2 = yield* Scope.make();
        {
          const h2 = yield* makeHarness({
            databasePath: dbPath,
            seedProjects: false,
          }).pipe(Scope.provide(scope2));

          const receipts = (yield* h2.projections.getThreadRecords(threadId, [
            "turnItems",
          ])).turnItems.filter(
            (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
          );
          assert.equal(receipts.length, 1);
          if (receipts[0]?.type === "system_notice") {
            assert.equal(receipts[0].voiceCallReceipt?.callId, crashedCallId);
            assert.equal(receipts[0].voiceCallReceipt?.entryCount, 1);
          }

          const neverReadyRow = yield* h2.voiceStore.getCall(threadId, neverReadyCallId);
          assert.isTrue(Option.isSome(neverReadyRow));
          if (Option.isSome(neverReadyRow)) {
            assert.equal(neverReadyRow.value.status, "finalized");
          }

          const unseen = yield* PromachosVoiceStore.forProvider(Option.some(h2.voiceStore), {
            threadId,
            providerThreadId: ProviderThreadId.make("pt-after-orphan-restart"),
            nativeThreadId: "native-after-orphan-restart",
          });
          assert.deepEqual(unseen.callIds, [crashedCallId]);
          assert.include(unseen.entries[0]!.text, "ORPHAN_TITLE_CRASH_FACT");

          // Second recovery pass is idempotent.
          yield* h2.voice.recoverPendingReceipts(threadId);
          const receiptsAfterSecond = (yield* h2.projections.getThreadRecords(threadId, [
            "turnItems",
          ])).turnItems.filter(
            (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
          );
          assert.equal(receiptsAfterSecond.length, 1);
          yield* Scope.close(scope2, Exit.void);
        }

        // (b) Simulated SQLite busy error failing markReceiptPending during finalizeOnce:
        // once busy clears, recovery emits exactly one receipt AND delivers speech to forProvider.
        let simulateSqliteBusy = true;
        const hBusy = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            markReceiptPending: (input) =>
              simulateSqliteBusy
                ? Effect.fail(
                    new PromachosVoiceStore.PromachosVoiceStoreError({
                      operation: "markReceiptPending",
                      cause: new Error("SQLITE_BUSY: database is locked"),
                    }),
                  )
                : base.markReceiptPending(input),
          }),
        });
        const sessionBusy = yield* hBusy.issueAuthSession(AuthStandardClientScopes, "busy-recover");
        const threadBusy = ThreadId.make("thread-mark-pending-busy-recover");
        yield* hBusy.createThread({ threadId: threadBusy, prismRole: "promachos" });

        const startBusy = yield* hBusy.voice.startVoiceCall(sessionBusy, { threadId: threadBusy });
        const clientBusy = yield* connectClientVoiceWs(
          `${hBusy.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startBusy.token)}`,
        );
        const connBusy = yield* hBusy.fakeGemini.nextConnection;
        yield* Deferred.await(connBusy.setupDeferred);
        yield* takeMatchingFrame(clientBusy.jsonFrames, (frame) => frame.type === "ready");

        yield* connBusy.sendJson({
          serverContent: {
            inputTranscription: {
              text: "Database failover key is SQLITE_BUSY_RECOVERED_FACT.",
              finished: true,
            },
          },
        });
        yield* takeMatchingFrame(
          clientBusy.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );

        yield* clientBusy.sendJson({ type: "hangup" });
        const endedBusy = yield* takeMatchingFrame(
          clientBusy.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.isUndefined(endedBusy.receiptTurnItemId);
        yield* Deferred.await(clientBusy.closed);

        // Clear simulated busy lock and trigger production recovery via getVoiceCallTranscript.
        simulateSqliteBusy = false;
        const recoveredTranscript = yield* hBusy.voice.getVoiceCallTranscript(sessionBusy, {
          threadId: threadBusy,
          callId: startBusy.callId,
        });
        assert.equal(recoveredTranscript.status, "finalized");
        assert.equal(recoveredTranscript.entries.length, 1);

        const busyReceipts = (yield* hBusy.projections.getThreadRecords(threadBusy, [
          "turnItems",
        ])).turnItems.filter(
          (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
        );
        assert.equal(busyReceipts.length, 1);

        const unseenBusy = yield* PromachosVoiceStore.forProvider(Option.some(hBusy.voiceStore), {
          threadId: threadBusy,
          providerThreadId: ProviderThreadId.make("pt-after-busy-recover"),
          nativeThreadId: "native-after-busy-recover",
        });
        assert.deepEqual(unseenBusy.callIds, [startBusy.callId]);
        assert.include(unseenBusy.entries[0]!.text, "SQLITE_BUSY_RECOVERED_FACT");
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "forwards intervening conn0 speech via clientContent before next audio on no-handle GoAway reconnect and preserves both messages from concurrent functionCalls",
    () =>
      Effect.gen(function* () {
        // 1. Hold conn1 setupComplete while a final spoken correction arrives on conn0;
        // once conn1 is released, conn1 MUST receive clientContent(turnComplete: false)
        // carrying that correction BEFORE the next client audio packet.
        const conn1Hold = createAsyncGate();
        const hGap = yield* makeHarness({
          holdSetupCompleteOnConnection: (connectionIndex) =>
            connectionIndex === 1 ? conn1Hold : null,
        });
        const sessionGap = yield* hGap.issueAuthSession(AuthStandardClientScopes, "goaway-gap");
        const threadGap = ThreadId.make("thread-goaway-intervening-speech");
        yield* hGap.createThread({ threadId: threadGap, prismRole: "promachos" });

        const startGap = yield* hGap.voice.startVoiceCall(sessionGap, { threadId: threadGap });
        const clientGap = yield* connectClientVoiceWs(
          `${hGap.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startGap.token)}`,
        );
        const conn0 = yield* hGap.fakeGemini.nextConnection;
        yield* Deferred.await(conn0.setupDeferred);
        yield* takeMatchingFrame(clientGap.jsonFrames, (frame) => frame.type === "ready");

        yield* conn0.sendJson({
          serverContent: {
            inputTranscription: { text: "Initial plan: use MySQL.", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientGap.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );

        // Trigger GoAway with NO resumption handle.
        yield* conn0.sendJson({ goAway: { timeLeft: "5s" } });
        yield* takeMatchingFrame(
          clientGap.jsonFrames,
          (frame) => frame.type === "state" && frame.state === "reconnecting",
        );

        // conn1 connects and sends setup (captured BEFORE the correction), then pauses before setupComplete.
        const conn1 = yield* hGap.fakeGemini.nextConnection;
        const conn1Setup = (yield* Deferred.await(conn1.setupDeferred)).setup as {
          systemInstruction: { parts: Array<{ text: string }> };
        };
        assert.include(conn1Setup.systemInstruction.parts[0]!.text, "Initial plan: use MySQL.");
        assert.notInclude(
          conn1Setup.systemInstruction.parts[0]!.text,
          "Correction: use PostgreSQL instead.",
        );

        // Final spoken correction arrives on conn0 WHILE conn1 is still handshaking!
        yield* conn0.sendJson({
          serverContent: {
            inputTranscription: {
              text: "Correction: use PostgreSQL instead.",
              finished: true,
            },
          },
        });
        yield* takeMatchingFrame(
          clientGap.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === true &&
            typeof frame.text === "string" &&
            frame.text.includes("PostgreSQL"),
        );

        // Release conn1 setupComplete -> server drains/closes conn0, replays correction via
        // clientContent (turnComplete: false) on conn1, then installs conn1 and emits listening.
        conn1Hold.release();
        const resumedState = yield* takeMatchingFrame(
          clientGap.jsonFrames,
          (frame) => frame.type === "state" && frame.state === "listening",
        );
        assert.include(resumedState.detail ?? "", "restored spoken transcript context");
        yield* Deferred.await(conn0.closed);

        // Send next audio frame from client and assert conn1 receives clientContent BEFORE audio!
        yield* clientGap.sendBinary(new Uint8Array([10, 20, 30, 40]));
        const firstConn1Msg = yield* takeMatchingInboxMessage(conn1.messages, () => true);
        const secondConn1Msg = yield* takeMatchingInboxMessage(conn1.messages, () => true);

        assert.isTrue("clientContent" in firstConn1Msg);
        const clientContent = firstConn1Msg.clientContent as {
          turnComplete: boolean;
          turns: Array<{ role: string; parts: Array<{ text: string }> }>;
        };
        assert.equal(clientContent.turnComplete, false);
        assert.equal(clientContent.turns.length, 1);
        assert.equal(clientContent.turns[0]!.role, "user");
        assert.include(
          clientContent.turns[0]!.parts[0]!.text,
          "Correction: use PostgreSQL instead.",
        );

        assert.isTrue("realtimeInput" in secondConn1Msg);

        yield* clientGap.sendJson({ type: "hangup" });
        yield* Deferred.await(clientGap.closed);

        const hConcurrent = yield* makeHarness({
          prismService: {
            resolve: () =>
              Effect.succeed({
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4-promachos-batch",
                },
              } as never),
          } as unknown as Prism.PrismService["Service"],
          providerRegistry: {} as ProviderRegistry.ProviderRegistry["Service"],
        });
        const sessionC = yield* hConcurrent.issueAuthSession(
          AuthStandardClientScopes,
          "concurrent",
        );

        // Call 1: materialize draft and hang up with 0 runs.
        const callC1 = yield* hConcurrent.voice.startVoiceCall(sessionC, {
          materializeDraft: {
            commandId: CommandId.make("draft-concurrent"),
            title: "Concurrent thread",
          },
        });
        const clientC1 = yield* connectClientVoiceWs(
          `${hConcurrent.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(callC1.token)}`,
        );
        const connC1 = yield* hConcurrent.fakeGemini.nextConnection;
        yield* Deferred.await(connC1.setupDeferred);
        yield* takeMatchingFrame(clientC1.jsonFrames, (frame) => frame.type === "ready");
        yield* clientC1.sendJson({ type: "hangup" });
        yield* Deferred.await(clientC1.closed);

        // Call 2: send TWO send_message calls inside ONE functionCalls array.
        const callC2 = yield* hConcurrent.voice.startVoiceCall(sessionC, {
          threadId: callC1.threadId,
        });
        const clientC2 = yield* connectClientVoiceWs(
          `${hConcurrent.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(callC2.token)}`,
        );
        const connC2 = yield* hConcurrent.fakeGemini.nextConnection;
        yield* Deferred.await(connC2.setupDeferred);
        yield* takeMatchingFrame(clientC2.jsonFrames, (frame) => frame.type === "ready");

        yield* connC2.sendJson({
          toolCall: {
            functionCalls: [
              { id: "tc-batch-1", name: "send_message", args: { text: "Concurrent first task." } },
              { id: "tc-batch-2", name: "send_message", args: { text: "Concurrent second task." } },
            ],
          },
        });
        yield* takeMatchingInboxMessage(connC2.messages, (msg) => "toolResponse" in msg);
        yield* takeMatchingInboxMessage(connC2.messages, (msg) => "toolResponse" in msg);

        const batchRecords = yield* hConcurrent.projections.getThreadRecords(callC1.threadId, [
          "messages",
        ]);
        const batchUsers = batchRecords.messages.filter((msg) => msg.role === "user");
        assert.equal(batchUsers.length, 2);
        assert.sameMembers(
          batchUsers.map((message) => message.text),
          ["Concurrent first task.", "Concurrent second task."],
        );

        yield* clientC2.sendJson({ type: "hangup" });
        yield* Deferred.await(clientC2.closed);
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );

  it.live(
    "protects newly admitted live calls from paused recovery queries, auto-recovers busy-failed calls on the first provider turn, and preserves post-clear checkpointed speech across restart",
    () =>
      Effect.gen(function* () {
        // 1. Paused getVoiceCallTranscript recovery query MUST NOT finalize a live call admitted
        // while the query was in flight; the live call keeps running and saves its speech.
        const queryEntered = yield* Deferred.make<void>();
        const queryRelease = yield* Deferred.make<void>();
        let pauseNextPendingList = false;
        const hRace = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            listPendingReceipts: (query) =>
              pauseNextPendingList
                ? Effect.gen(function* () {
                    pauseNextPendingList = false;
                    yield* Deferred.succeed(queryEntered, undefined);
                    yield* Deferred.await(queryRelease);
                    return yield* base.listPendingReceipts(query);
                  })
                : base.listPendingReceipts(query),
          }),
        });
        const sessionRace = yield* hRace.issueAuthSession(AuthStandardClientScopes, "race-read");
        const threadRace = ThreadId.make("thread-paused-recovery-race");
        yield* hRace.createThread({ threadId: threadRace, prismRole: "promachos" });

        const oldCallId = PromachosVoiceCallId.make("voice:old-finalized-race");
        yield* hRace.voiceStore.createCall({
          callId: oldCallId,
          threadId: threadRace,
          model: DEFAULT_PROMACHOS_VOICE_MODEL,
          voice: DEFAULT_PROMACHOS_VOICE_NAME,
          language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
          startedAt: IsoDateTime.make("2026-12-09T20:00:00.000Z"),
          afterRunOrdinal: 0,
        });
        yield* hRace.voiceStore.finalizeCall({
          callId: oldCallId,
          title: "Old call",
          endedAt: IsoDateTime.make("2026-12-09T20:00:30.000Z"),
          durationSeconds: 30,
          endReason: "hangup",
          afterRunOrdinal: 0,
          receiptTurnItemId: TurnItemId.make(`voice-call:${oldCallId}`),
          entries: [
            {
              id: "old-e1",
              speaker: "user",
              text: "Earlier call text",
              timestamp: IsoDateTime.make("2026-12-09T20:00:10.000Z"),
            },
          ],
        });

        // Start reading the old transcript (sampling activeSlot === null), then pause inside DB query.
        pauseNextPendingList = true;
        const readOldFiber = yield* Effect.forkChild(
          hRace.voice.getVoiceCallTranscript(sessionRace, {
            threadId: threadRace,
            callId: oldCallId,
          }),
        );
        yield* Deferred.await(queryEntered);

        // Admit a brand-new live call on the same thread and wait until ready!
        const startLive = yield* hRace.voice.startVoiceCall(sessionRace, { threadId: threadRace });
        const clientLive = yield* connectClientVoiceWs(
          `${hRace.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startLive.token)}`,
        );
        const connLive = yield* hRace.fakeGemini.nextConnection;
        yield* Deferred.await(connLive.setupDeferred);
        yield* takeMatchingFrame(clientLive.jsonFrames, (frame) => frame.type === "ready");

        // Release the paused recovery query and let getVoiceCallTranscript complete.
        yield* Deferred.succeed(queryRelease, undefined);
        const oldTranscript = yield* Fiber.join(readOldFiber);
        assert.equal(oldTranscript.callId, oldCallId);

        // Live call MUST STILL be active (not prematurely finalized by the stale recovery query)!
        const midCallRow = yield* hRace.voiceStore.getCall(threadRace, startLive.callId);
        assert.isTrue(Option.isSome(midCallRow));
        if (Option.isSome(midCallRow)) {
          assert.equal(midCallRow.value.status, "active");
        }

        // Speak on the live call and hang up normally -> utterance MUST survive!
        yield* connLive.sendJson({
          serverContent: {
            inputTranscription: {
              text: "Live utterance LIVE_CALL_SURVIVED_CONCURRENT_RECOVERY.",
              finished: true,
            },
          },
        });
        yield* takeMatchingFrame(
          clientLive.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientLive.sendJson({ type: "hangup" });
        const endedLive = yield* takeMatchingFrame(
          clientLive.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.isDefined(endedLive.receiptTurnItemId);
        yield* Deferred.await(clientLive.closed);

        const liveTranscript = yield* hRace.voice.getVoiceCallTranscript(sessionRace, {
          threadId: threadRace,
          callId: startLive.callId,
        });
        assert.equal(liveTranscript.status, "finalized");
        assert.equal(liveTranscript.entries.length, 1);
        assert.include(liveTranscript.entries[0]!.text, "LIVE_CALL_SURVIVED_CONCURRENT_RECOVERY");

        // 2. Temporary SQLite busy failing markReceiptPending on hangup -> once busy clears,
        // the VERY FIRST provider context read (forProvider) recovers the call automatically
        // BEFORE any getVoiceCallTranscript call or server restart!
        let busyWindow = true;
        const hAuto = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            markReceiptPending: (input) =>
              busyWindow
                ? Effect.fail(
                    new PromachosVoiceStore.PromachosVoiceStoreError({
                      operation: "markReceiptPending",
                      cause: new Error("SQLITE_BUSY: database is locked"),
                    }),
                  )
                : base.markReceiptPending(input),
          }),
        });
        const sessionAuto = yield* hAuto.issueAuthSession(AuthStandardClientScopes, "auto-turn");
        const threadAuto = ThreadId.make("thread-busy-first-text-turn");
        yield* hAuto.createThread({ threadId: threadAuto, prismRole: "promachos" });

        const startAuto = yield* hAuto.voice.startVoiceCall(sessionAuto, { threadId: threadAuto });
        const clientAuto = yield* connectClientVoiceWs(
          `${hAuto.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startAuto.token)}`,
        );
        const connAuto = yield* hAuto.fakeGemini.nextConnection;
        yield* Deferred.await(connAuto.setupDeferred);
        yield* takeMatchingFrame(clientAuto.jsonFrames, (frame) => frame.type === "ready");
        yield* connAuto.sendJson({
          serverContent: {
            inputTranscription: {
              text: "Secret code is BUSY_RECOVERED_ON_FIRST_TEXT_TURN.",
              finished: true,
            },
          },
        });
        yield* takeMatchingFrame(
          clientAuto.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientAuto.sendJson({ type: "hangup" });
        const endedAuto = yield* takeMatchingFrame(
          clientAuto.jsonFrames,
          (frame) => frame.type === "ended",
        );
        assert.isUndefined(endedAuto.receiptTurnItemId);
        yield* Deferred.await(clientAuto.closed);

        // Storage recovers; immediately invoke production forProvider WITHOUT getVoiceCallTranscript or restart!
        busyWindow = false;
        const firstTextTurnContext = yield* PromachosVoiceStore.forProvider(
          Option.some(hAuto.voiceStore),
          {
            threadId: threadAuto,
            providerThreadId: ProviderThreadId.make("pt-first-turn-after-busy"),
            nativeThreadId: "native-first-turn-after-busy",
          },
        );
        assert.deepEqual(firstTextTurnContext.callIds, [startAuto.callId]);
        assert.include(firstTextTurnContext.entries[0]!.text, "BUSY_RECOVERED_ON_FIRST_TEXT_TURN");
        const autoReceipts = (yield* hAuto.projections.getThreadRecords(threadAuto, [
          "turnItems",
        ])).turnItems.filter(
          (item) => item.type === "system_notice" && item.voiceCallReceipt !== undefined,
        );
        assert.equal(autoReceipts.length, 1);

        // 3. Post-clear checkpointed speech survives server restart during title generation,
        // while a call completed before the manual /clear boundary stays excluded.
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-voice-post-clear-crash-" });
        const dbPath = pathSvc.join(tmpDir, "voice-post-clear.sqlite");
        const threadClear = ThreadId.make("thread-post-clear-restart");
        const titleEntered = yield* Deferred.make<void>();
        const titleHold = yield* Deferred.make<void>();
        let preClearCallId: PromachosVoiceCallId;
        let postClearCallId: PromachosVoiceCallId;

        const scope1 = yield* Scope.make();
        {
          const h1 = yield* makeHarness({
            databasePath: dbPath,
            configOverrides: {
              titleGenerator: () =>
                Deferred.succeed(titleEntered, undefined).pipe(
                  Effect.andThen(Deferred.await(titleHold)),
                  Effect.as("Never finishes"),
                ),
            },
          }).pipe(Scope.provide(scope1));
          const s1 = yield* h1.issueAuthSession(AuthStandardClientScopes, "post-clear");
          yield* h1.createThread({ threadId: threadClear, prismRole: "promachos" });

          // Seed a finalized call from BEFORE the manual /clear boundary (afterRunOrdinal = 0).
          preClearCallId = PromachosVoiceCallId.make("voice:pre-clear-excluded");
          yield* h1.voiceStore.createCall({
            callId: preClearCallId,
            threadId: threadClear,
            model: DEFAULT_PROMACHOS_VOICE_MODEL,
            voice: DEFAULT_PROMACHOS_VOICE_NAME,
            language: DEFAULT_PROMACHOS_VOICE_LANGUAGE,
            startedAt: IsoDateTime.make("2026-12-09T20:10:00.000Z"),
            afterRunOrdinal: 0,
          });
          yield* h1.voiceStore.finalizeCall({
            callId: preClearCallId,
            title: "Before clear",
            endedAt: IsoDateTime.make("2026-12-09T20:10:30.000Z"),
            durationSeconds: 30,
            endReason: "hangup",
            afterRunOrdinal: 0,
            receiptTurnItemId: TurnItemId.make(`voice-call:${preClearCallId}`),
            entries: [
              {
                id: "pre-clear-e1",
                speaker: "user",
                text: "PRE_CLEAR_SPEECH_MUST_BE_EXCLUDED",
                timestamp: IsoDateTime.make("2026-12-09T20:10:15.000Z"),
              },
            ],
          });

          const scored =
            yield* Deferred.make<
              Parameters<VoiceContext.PromachosVoiceContextmdSession["scoreUserSpeech"]>[0]
            >();
          const create = VoiceContext.createPromachosVoiceContextmdSession;
          using _session = vi
            .spyOn(VoiceContext, "createPromachosVoiceContextmdSession")
            .mockImplementation((options) =>
              create(options).pipe(
                Effect.map((real) => ({
                  ...real,
                  scoreUserSpeech: (input) => {
                    Deferred.doneUnsafe(scored, Effect.succeed(input));
                    return real.scoreUserSpeech(input);
                  },
                })),
              ),
            );
          // Admit Call B at ordinal 0 (BEFORE /clear runs!).
          const startB = yield* h1.voice.startVoiceCall(s1, { threadId: threadClear });
          postClearCallId = startB.callId;
          const clientB = yield* connectClientVoiceWs(
            `${h1.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startB.token)}`,
          ).pipe(Scope.provide(scope1));
          const connB = yield* h1.fakeGemini.nextConnection;
          yield* Deferred.await(connB.setupDeferred);
          yield* takeMatchingFrame(clientB.jsonFrames, (frame) => frame.type === "ready");

          // Speak ONE fact BEFORE the mid-call manual /clear boundary (ordinal 0).
          yield* connB.sendJson({
            serverContent: {
              inputTranscription: {
                text: "Before clear: MIDCALL_PRE_CLEAR_SECRET.",
                finished: false,
              },
            },
          });
          yield* takeMatchingFrame(
            clientB.jsonFrames,
            (frame) =>
              frame.type === "transcript" &&
              frame.final === false &&
              typeof frame.text === "string" &&
              frame.text.includes("MIDCALL_PRE_CLEAR_SECRET"),
          );

          // Manual /clear (freshContext: true) run completes at ordinal 1 WHILE Call B is open!
          const nowUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 12, 0));
          const clearRunId = RunId.make("run-manual-clear-1");
          yield* h1.eventSink.write({
            events: [
              {
                id: yield* h1.ids.allocate.event({
                  threadId: threadClear,
                  commandId: CommandId.make("post-clear:run1"),
                }),
                type: "run.created",
                threadId: threadClear,
                runId: clearRunId,
                occurredAt: nowUtc,
                payload: {
                  id: clearRunId,
                  threadId: threadClear,
                  ordinal: 1,
                  status: "completed",
                  userMessageId: MessageId.make("msg-manual-clear-1"),
                  modelSelection: {
                    instanceId: ProviderInstanceId.make("codex"),
                    model: "gpt-5.4",
                  },
                  providerInstanceId: ProviderInstanceId.make("codex"),
                  providerThreadId: ProviderThreadId.make("pt-clear-1"),
                  rootNodeId: NodeId.make("node-clear-1"),
                  activeAttemptId: null,
                  requestedAt: nowUtc,
                  startedAt: nowUtc,
                  completedAt: nowUtc,
                  checkpointId: null,
                  contextHandoffId: null,
                  freshContext: true,
                },
              },
            ],
          });

          yield* connB.sendJson({
            serverContent: { inputTranscription: { text: "", finished: true } },
          });
          yield* takeMatchingFrame(
            clientB.jsonFrames,
            (frame) => frame.type === "transcript" && frame.final === true,
          );
          const input = yield* Deferred.await(scored);
          assert.equal(input.boundary, 1);
          assert.isNull(VoiceContext.voiceWindow(input.entries, input.entryId, input.boundary));

          // User now speaks AFTER the manual /clear boundary -> checkpoint updates after_run_ordinal!
          yield* connB.sendJson({
            serverContent: {
              inputTranscription: {
                text: "After clear: POST_CLEAR_SPEECH_SURVIVES_RESTART.",
                finished: true,
              },
            },
          });
          yield* takeMatchingFrame(
            clientB.jsonFrames,
            (frame) => frame.type === "transcript" && frame.final === true,
          );

          // Hang up -> block inside title generation -> crash/close server scope!
          yield* clientB.sendJson({ type: "hangup" });
          yield* Deferred.await(titleEntered);
          yield* Scope.close(scope1, Exit.void);
        }

        // Reopen SQLite in fresh server scope -> startup recovery recovers Call B with ordinal 1!
        const scope2 = yield* Scope.make();
        {
          const h2 = yield* makeHarness({
            databasePath: dbPath,
            seedProjects: false,
          }).pipe(Scope.provide(scope2));
          const s2 = yield* h2.issueAuthSession(AuthStandardClientScopes, "post-clear-read");

          // User-visible transcript RPC MUST retain BOTH pre-clear and post-clear utterances!
          const fullCallB = yield* h2.voice.getVoiceCallTranscript(s2, {
            threadId: threadClear,
            callId: postClearCallId,
          });
          assert.equal(fullCallB.entries.length, 2);
          assert.include(fullCallB.entries[0]!.text, "MIDCALL_PRE_CLEAR_SECRET");
          assert.include(fullCallB.entries[1]!.text, "POST_CLEAR_SPEECH_SURVIVES_RESTART");

          // Provider context MUST replay ONLY the post-clear utterance and NEVER either pre-clear fact!
          const unseenAfterRestart = yield* PromachosVoiceStore.forProvider(
            Option.some(h2.voiceStore),
            {
              threadId: threadClear,
              providerThreadId: ProviderThreadId.make("pt-after-clear-restart"),
              nativeThreadId: "native-after-clear-restart",
            },
          );
          assert.deepEqual(unseenAfterRestart.callIds, [postClearCallId]);
          const providerText = unseenAfterRestart.entries.map((entry) => entry.text).join("\n");
          assert.include(providerText, "POST_CLEAR_SPEECH_SURVIVES_RESTART");
          assert.notInclude(providerText, "MIDCALL_PRE_CLEAR_SECRET");
          assert.notInclude(providerText, "PRE_CLEAR_SPEECH_MUST_BE_EXCLUDED");
          yield* Scope.close(scope2, Exit.void);
        }

        // 4. Failed checkpointEntries (SQLITE_BUSY) MUST NOT emit final: true; instead emit
        // non-fatal transcript_persistence_failed error and retain the entry for the next flush.
        let failCheckpoint = true;
        let checkpointAttempts = 0;
        let checkpointSuccesses = 0;
        const hCkFail = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            checkpointEntries: (input) => {
              checkpointAttempts += 1;
              if (failCheckpoint) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "checkpointEntries",
                    cause: new Error("SQLITE_BUSY: database is locked"),
                  }),
                );
              }
              return base.checkpointEntries(input).pipe(
                Effect.tap(() =>
                  Effect.sync(() => {
                    checkpointSuccesses += 1;
                  }),
                ),
              );
            },
          }),
        });
        const sCk = yield* hCkFail.issueAuthSession(AuthStandardClientScopes, "ck-fail");
        const threadCk = ThreadId.make("thread-checkpoint-fail-no-final");
        yield* hCkFail.createThread({ threadId: threadCk, prismRole: "promachos" });
        const startCk = yield* hCkFail.voice.startVoiceCall(sCk, { threadId: threadCk });
        const clientCk = yield* connectClientVoiceWs(
          `${hCkFail.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startCk.token)}`,
        );
        const connCk = yield* hCkFail.fakeGemini.nextConnection;
        yield* Deferred.await(connCk.setupDeferred);
        yield* takeMatchingFrame(clientCk.jsonFrames, (frame) => frame.type === "ready");

        // Utterance 1 arrives while SQLite checkpointing is failing -> expect non-fatal error, NOT final: true!
        yield* connCk.sendJson({
          serverContent: {
            inputTranscription: { text: "Utterance during SQLite busy.", finished: true },
          },
        });
        const framesDuringBusy: Array<Record<string, unknown>> = [];
        while (true) {
          const frame = yield* Queue.take(clientCk.jsonFrames);
          framesDuringBusy.push(frame);
          if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
            assert.equal(frame.fatal, false);
            break;
          }
        }
        assert.isFalse(
          framesDuringBusy.some((frame) => frame.type === "transcript" && frame.final === true),
        );
        // Retried once before emitting persistence error.
        assert.isAtLeast(checkpointAttempts, 2);
        assert.equal(checkpointSuccesses, 0);

        // Storage recovers -> Utterance 2 succeeds checkpointing and acknowledges final: true AFTER persistence,
        // flushing BOTH entries cleanly.
        failCheckpoint = false;
        yield* connCk.sendJson({
          serverContent: {
            inputTranscription: { text: "Utterance after storage recovered.", finished: true },
          },
        });
        const finalFrameAfterRecovery = yield* takeMatchingFrame(
          clientCk.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        assert.equal(checkpointSuccesses, 1);
        assert.include(String(finalFrameAfterRecovery.text), "Utterance after storage recovered.");

        yield* clientCk.sendJson({ type: "hangup" });
        yield* Deferred.await(clientCk.closed);

        const ckTranscript = yield* hCkFail.voice.getVoiceCallTranscript(sCk, {
          threadId: threadCk,
          callId: startCk.callId,
        });
        assert.equal(ckTranscript.entries.length, 2);
        assert.include(ckTranscript.entries[0]!.text, "Utterance during SQLite busy.");
        assert.include(ckTranscript.entries[1]!.text, "Utterance after storage recovered.");

        // 5. Partial utterance buffered BEFORE manual /clear (finished: false) splits at its
        // original ordinal when post-clear speech arrives: receipt keeps both, provider sees ONLY
        // the post-clear fact with neutral header "Voice chat" (no pre-clear text or title leak).
        const hPartial = yield* makeHarness({
          configOverrides: {
            titleGenerator: () => Effect.succeed("PRE_CLEAR_PARTIAL_TITLE_SECRET"),
          },
        });
        const sPartial = yield* hPartial.issueAuthSession(
          AuthStandardClientScopes,
          "partial-clear",
        );
        const threadPartial = ThreadId.make("thread-partial-spans-clear");
        yield* hPartial.createThread({ threadId: threadPartial, prismRole: "promachos" });
        const startPartial = yield* hPartial.voice.startVoiceCall(sPartial, {
          threadId: threadPartial,
        });
        const clientPartial = yield* connectClientVoiceWs(
          `${hPartial.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startPartial.token)}`,
        );
        const connPartial = yield* hPartial.fakeGemini.nextConnection;
        yield* Deferred.await(connPartial.setupDeferred);
        yield* takeMatchingFrame(clientPartial.jsonFrames, (frame) => frame.type === "ready");

        // Send partial pre-clear chunk (finished: false) and observe partial transcript frame.
        yield* connPartial.sendJson({
          serverContent: {
            inputTranscription: { text: "PENDING_BEFORE_CLEAR", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientPartial.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === false &&
            typeof frame.text === "string" &&
            frame.text.includes("PENDING_BEFORE_CLEAR"),
        );

        // Execute manual /clear (freshContext: true, ordinal 1) while partial chunk is buffered!
        const partialClearUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 20, 0));
        const partialClearRunId = RunId.make("run-partial-clear-1");
        yield* hPartial.eventSink.write({
          events: [
            {
              id: yield* hPartial.ids.allocate.event({
                threadId: threadPartial,
                commandId: CommandId.make("partial-clear:run1"),
              }),
              type: "run.created",
              threadId: threadPartial,
              runId: partialClearRunId,
              occurredAt: partialClearUtc,
              payload: {
                id: partialClearRunId,
                threadId: threadPartial,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-partial-clear-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-partial-clear-1"),
                rootNodeId: NodeId.make("node-partial-clear-1"),
                activeAttemptId: null,
                requestedAt: partialClearUtc,
                startedAt: partialClearUtc,
                completedAt: partialClearUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        // Send post-clear final chunk -> pre-clear prefix splits at ordinal 0, post-clear at ordinal 1!
        yield* connPartial.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_FINAL_FACT", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientPartial.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === true &&
            typeof frame.text === "string" &&
            frame.text.includes("POST_CLEAR_FINAL_FACT"),
        );

        yield* clientPartial.sendJson({ type: "hangup" });
        yield* Deferred.await(clientPartial.closed);

        // User-visible receipt keeps full title and BOTH entries.
        const partialReceiptTranscript = yield* hPartial.voice.getVoiceCallTranscript(sPartial, {
          threadId: threadPartial,
          callId: startPartial.callId,
        });
        assert.equal(partialReceiptTranscript.title, "PRE_CLEAR_PARTIAL_TITLE_SECRET");
        assert.equal(partialReceiptTranscript.entries.length, 2);
        assert.include(partialReceiptTranscript.entries[0]!.text, "PENDING_BEFORE_CLEAR");
        assert.include(partialReceiptTranscript.entries[1]!.text, "POST_CLEAR_FINAL_FACT");

        // First provider read contains ONLY post-clear fact and NEVER pre-clear prefix or title!
        const partialProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hPartial.voiceStore),
          {
            threadId: threadPartial,
            providerThreadId: ProviderThreadId.make("pt-after-partial-clear"),
            nativeThreadId: "native-after-partial-clear",
          },
        );
        assert.deepEqual(partialProviderCtx.callIds, [startPartial.callId]);
        const partialProviderText = partialProviderCtx.entries.map((e) => e.text).join("\n");
        assert.include(partialProviderText, "POST_CLEAR_FINAL_FACT");
        assert.include(partialProviderText, "Voice chat");
        assert.notInclude(partialProviderText, "PENDING_BEFORE_CLEAR");
        assert.notInclude(partialProviderText, "PRE_CLEAR_PARTIAL_TITLE_SECRET");

        // 6. Ordinary freshContext: false run between partial and final MUST NOT split the
        // utterance into two entries.
        const hNoSplit = yield* makeHarness();
        const sNoSplit = yield* hNoSplit.issueAuthSession(AuthStandardClientScopes, "no-split");
        const threadNoSplit = ThreadId.make("thread-ordinary-run-no-split");
        yield* hNoSplit.createThread({ threadId: threadNoSplit, prismRole: "promachos" });
        const startNoSplit = yield* hNoSplit.voice.startVoiceCall(sNoSplit, {
          threadId: threadNoSplit,
        });
        const clientNoSplit = yield* connectClientVoiceWs(
          `${hNoSplit.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startNoSplit.token)}`,
        );
        const connNoSplit = yield* hNoSplit.fakeGemini.nextConnection;
        yield* Deferred.await(connNoSplit.setupDeferred);
        yield* takeMatchingFrame(clientNoSplit.jsonFrames, (frame) => frame.type === "ready");

        yield* connNoSplit.sendJson({
          serverContent: {
            inputTranscription: { text: "First half ", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientNoSplit.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        // Start/complete an ordinary freshContext: false run (ordinal 1).
        const ordinaryUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 25, 0));
        const ordinaryRunId = RunId.make("run-ordinary-no-clear-1");
        yield* hNoSplit.eventSink.write({
          events: [
            {
              id: yield* hNoSplit.ids.allocate.event({
                threadId: threadNoSplit,
                commandId: CommandId.make("no-split:run1"),
              }),
              type: "run.created",
              threadId: threadNoSplit,
              runId: ordinaryRunId,
              occurredAt: ordinaryUtc,
              payload: {
                id: ordinaryRunId,
                threadId: threadNoSplit,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-ordinary-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-ordinary-1"),
                rootNodeId: NodeId.make("node-ordinary-1"),
                activeAttemptId: null,
                requestedAt: ordinaryUtc,
                startedAt: ordinaryUtc,
                completedAt: ordinaryUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: false,
              },
            },
          ],
        });

        yield* connNoSplit.sendJson({
          serverContent: {
            inputTranscription: { text: "and second half.", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientNoSplit.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientNoSplit.sendJson({ type: "hangup" });
        yield* Deferred.await(clientNoSplit.closed);

        const noSplitTranscript = yield* hNoSplit.voice.getVoiceCallTranscript(sNoSplit, {
          threadId: threadNoSplit,
          callId: startNoSplit.callId,
        });
        assert.equal(noSplitTranscript.entries.length, 1);
        assert.equal(noSplitTranscript.entries[0]!.text, "First half and second half.");

        // 7. Whitespace-only partial (" ") before manual /clear MUST NOT latch pre-clear ordinal;
        // post-clear final text MUST be stamped with the post-clear ordinal and delivered to forProvider.
        const hWs = yield* makeHarness();
        const sWs = yield* hWs.issueAuthSession(AuthStandardClientScopes, "ws-partial");
        const threadWs = ThreadId.make("thread-whitespace-partial-clear");
        yield* hWs.createThread({ threadId: threadWs, prismRole: "promachos" });
        const startWs = yield* hWs.voice.startVoiceCall(sWs, { threadId: threadWs });
        const clientWs = yield* connectClientVoiceWs(
          `${hWs.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startWs.token)}`,
        );
        const connWs = yield* hWs.fakeGemini.nextConnection;
        yield* Deferred.await(connWs.setupDeferred);
        yield* takeMatchingFrame(clientWs.jsonFrames, (frame) => frame.type === "ready");

        yield* connWs.sendJson({
          serverContent: {
            inputTranscription: { text: " ", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientWs.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        const wsClearUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 30, 0));
        const wsClearRunId = RunId.make("run-ws-clear-1");
        yield* hWs.eventSink.write({
          events: [
            {
              id: yield* hWs.ids.allocate.event({
                threadId: threadWs,
                commandId: CommandId.make("ws-clear:run1"),
              }),
              type: "run.created",
              threadId: threadWs,
              runId: wsClearRunId,
              occurredAt: wsClearUtc,
              payload: {
                id: wsClearRunId,
                threadId: threadWs,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-ws-clear-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-ws-clear-1"),
                rootNodeId: NodeId.make("node-ws-clear-1"),
                activeAttemptId: null,
                requestedAt: wsClearUtc,
                startedAt: wsClearUtc,
                completedAt: wsClearUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        yield* connWs.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_FINAL_FACT", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientWs.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientWs.sendJson({ type: "hangup" });
        yield* Deferred.await(clientWs.closed);

        const wsTranscript = yield* hWs.voice.getVoiceCallTranscript(sWs, {
          threadId: threadWs,
          callId: startWs.callId,
        });
        assert.equal(wsTranscript.entries.length, 1);
        assert.equal(wsTranscript.entries[0]!.text, "POST_CLEAR_FINAL_FACT");

        const wsProviderCtx = yield* PromachosVoiceStore.forProvider(Option.some(hWs.voiceStore), {
          threadId: threadWs,
          providerThreadId: ProviderThreadId.make("pt-after-ws-clear"),
          nativeThreadId: "native-after-ws-clear",
        });
        assert.deepEqual(wsProviderCtx.callIds, [startWs.callId]);
        assert.include(wsProviderCtx.entries[0]!.text, "POST_CLEAR_FINAL_FACT");

        // 8. Round 8 #1a: a single transient SQLITE_BUSY error on the post-clear final chunk's
        // context-position lookup must never fall back to 0 or leak PENDING_BEFORE_CLEAR; retry
        // succeeds and delivers POST_CLEAR_FINAL_FACT to forProvider with a neutral header.
        let transientBusyRemaining = 0;
        const hBusyOnce = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) => {
              if (transientBusyRemaining > 0) {
                transientBusyRemaining -= 1;
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "getThreadContextPosition",
                    cause: new Error("SQLITE_BUSY: transient boundary lookup error"),
                  }),
                );
              }
              return base.getThreadContextPosition(tid, maxOrdinal);
            },
          }),
        });
        const sBusyOnce = yield* hBusyOnce.issueAuthSession(AuthStandardClientScopes, "busy-once");
        const threadBusyOnce = ThreadId.make("thread-boundary-busy-once");
        yield* hBusyOnce.createThread({ threadId: threadBusyOnce, prismRole: "promachos" });
        const startBusyOnce = yield* hBusyOnce.voice.startVoiceCall(sBusyOnce, {
          threadId: threadBusyOnce,
        });
        const clientBusyOnce = yield* connectClientVoiceWs(
          `${hBusyOnce.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startBusyOnce.token)}`,
        );
        const connBusyOnce = yield* hBusyOnce.fakeGemini.nextConnection;
        yield* Deferred.await(connBusyOnce.setupDeferred);
        yield* takeMatchingFrame(clientBusyOnce.jsonFrames, (frame) => frame.type === "ready");

        yield* connBusyOnce.sendJson({
          serverContent: {
            inputTranscription: { text: "PENDING_BEFORE_CLEAR", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientBusyOnce.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        const busyOnceClearUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 35, 0));
        const busyOnceClearRunId = RunId.make("run-busy-once-clear-1");
        yield* hBusyOnce.eventSink.write({
          events: [
            {
              id: yield* hBusyOnce.ids.allocate.event({
                threadId: threadBusyOnce,
                commandId: CommandId.make("busy-once-clear:run1"),
              }),
              type: "run.created",
              threadId: threadBusyOnce,
              runId: busyOnceClearRunId,
              occurredAt: busyOnceClearUtc,
              payload: {
                id: busyOnceClearRunId,
                threadId: threadBusyOnce,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-busy-once-clear-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-busy-once-clear-1"),
                rootNodeId: NodeId.make("node-busy-once-clear-1"),
                activeAttemptId: null,
                requestedAt: busyOnceClearUtc,
                startedAt: busyOnceClearUtc,
                completedAt: busyOnceClearUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        transientBusyRemaining = 1;
        yield* connBusyOnce.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_FINAL_FACT", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientBusyOnce.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === true &&
            frame.text === "POST_CLEAR_FINAL_FACT",
        );
        yield* clientBusyOnce.sendJson({ type: "hangup" });
        yield* Deferred.await(clientBusyOnce.closed);

        const busyOnceProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hBusyOnce.voiceStore),
          {
            threadId: threadBusyOnce,
            providerThreadId: ProviderThreadId.make("pt-after-busy-once"),
            nativeThreadId: "native-after-busy-once",
          },
        );
        assert.deepEqual(busyOnceProviderCtx.callIds, [startBusyOnce.callId]);
        assert.include(busyOnceProviderCtx.entries[0]!.text, 'Voice call "Voice chat"');
        assert.include(busyOnceProviderCtx.entries[0]!.text, "POST_CLEAR_FINAL_FACT");
        assert.notInclude(busyOnceProviderCtx.entries[0]!.text, "PENDING_BEFORE_CLEAR");

        // 9. Round 9 fail-closed contract: sustained SQLITE_BUSY across the post-clear final chunk
        // isolates PENDING_BEFORE_CLEAR_SUSTAINED at ordinal 0, records the outage entry as
        // freshContextOrdinal: null with transcript_persistence_failed (no final: true), and
        // excludes it across /clear (minOrdinal > 0) while keeping both entries in the receipt.
        let failPositionGate = false;
        const hBusySustained = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) => {
              if (failPositionGate) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "getThreadContextPosition",
                    cause: new Error("SQLITE_BUSY: sustained boundary lookup error"),
                  }),
                );
              }
              return base.getThreadContextPosition(tid, maxOrdinal);
            },
          }),
        });
        const sBusySustained = yield* hBusySustained.issueAuthSession(
          AuthStandardClientScopes,
          "busy-sustained",
        );
        const threadBusySustained = ThreadId.make("thread-boundary-busy-sustained");
        yield* hBusySustained.createThread({
          threadId: threadBusySustained,
          prismRole: "promachos",
        });
        const startBusySustained = yield* hBusySustained.voice.startVoiceCall(sBusySustained, {
          threadId: threadBusySustained,
        });
        const clientBusySustained = yield* connectClientVoiceWs(
          `${hBusySustained.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startBusySustained.token)}`,
        );
        const connBusySustained = yield* hBusySustained.fakeGemini.nextConnection;
        yield* Deferred.await(connBusySustained.setupDeferred);
        yield* takeMatchingFrame(clientBusySustained.jsonFrames, (frame) => frame.type === "ready");

        yield* connBusySustained.sendJson({
          serverContent: {
            inputTranscription: { text: "PENDING_BEFORE_CLEAR_SUSTAINED", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientBusySustained.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        const busySustainedClearUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 40, 0));
        const busySustainedClearRunId = RunId.make("run-busy-sustained-clear-1");
        yield* hBusySustained.eventSink.write({
          events: [
            {
              id: yield* hBusySustained.ids.allocate.event({
                threadId: threadBusySustained,
                commandId: CommandId.make("busy-sustained-clear:run1"),
              }),
              type: "run.created",
              threadId: threadBusySustained,
              runId: busySustainedClearRunId,
              occurredAt: busySustainedClearUtc,
              payload: {
                id: busySustainedClearRunId,
                threadId: threadBusySustained,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-busy-sustained-clear-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-busy-sustained-clear-1"),
                rootNodeId: NodeId.make("node-busy-sustained-clear-1"),
                activeAttemptId: null,
                requestedAt: busySustainedClearUtc,
                startedAt: busySustainedClearUtc,
                completedAt: busySustainedClearUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        failPositionGate = true;
        yield* connBusySustained.sendJson({
          serverContent: {
            inputTranscription: { text: "OUTAGE_UNCERTAIN_FACT", finished: true },
          },
        });
        const seenFramesDuringBusy: Array<Record<string, unknown>> = [];
        for (;;) {
          const frame = yield* Queue.take(clientBusySustained.jsonFrames);
          seenFramesDuringBusy.push(frame);
          if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
            break;
          }
        }
        assert.isFalse(
          seenFramesDuringBusy.some(
            (frame) =>
              frame.type === "transcript" &&
              frame.final === true &&
              typeof frame.text === "string" &&
              frame.text.includes("OUTAGE_UNCERTAIN_FACT"),
          ),
        );

        failPositionGate = false;
        yield* clientBusySustained.sendJson({ type: "hangup" });
        yield* Deferred.await(clientBusySustained.closed);

        const busySustainedTranscript = yield* hBusySustained.voice.getVoiceCallTranscript(
          sBusySustained,
          {
            threadId: threadBusySustained,
            callId: startBusySustained.callId,
          },
        );
        assert.equal(busySustainedTranscript.entries.length, 2);
        assert.equal(busySustainedTranscript.entries[0]!.text, "PENDING_BEFORE_CLEAR_SUSTAINED");
        assert.equal(busySustainedTranscript.entries[0]!.freshContextOrdinal, 0);
        assert.equal(busySustainedTranscript.entries[1]!.text, "OUTAGE_UNCERTAIN_FACT");
        assert.isNull(busySustainedTranscript.entries[1]!.freshContextOrdinal);

        const busySustainedProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hBusySustained.voiceStore),
          {
            threadId: threadBusySustained,
            providerThreadId: ProviderThreadId.make("pt-after-busy-sustained"),
            nativeThreadId: "native-after-busy-sustained",
          },
        );
        assert.deepEqual(busySustainedProviderCtx.callIds, []);
        assert.deepEqual(busySustainedProviderCtx.entries, []);

        // 10. Round 8 #2: concurrent manual /clear interleaving during the first meaningful
        // partial's atomic context-position lookup can never latch an impossible (0, 1) pair:
        // (a) paused before SQLite read -> reads (1, 1) consistently and delivers post-clear words;
        // (b) paused after SQLite read returns (0, 0) -> splits cleanly on the post-clear final chunk.
        const beforeQueryEntered = yield* Deferred.make<void>();
        const beforeQueryRelease = yield* Deferred.make<void>();
        let beforeQueryCalls = 0;
        const hInterleaveBefore = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) =>
              Effect.gen(function* () {
                beforeQueryCalls += 1;
                if (beforeQueryCalls === 2) {
                  yield* Deferred.succeed(beforeQueryEntered, undefined);
                  yield* Deferred.await(beforeQueryRelease);
                }
                return yield* base.getThreadContextPosition(tid, maxOrdinal);
              }),
          }),
        });
        const sInterleaveBefore = yield* hInterleaveBefore.issueAuthSession(
          AuthStandardClientScopes,
          "interleave-before",
        );
        const threadInterleaveBefore = ThreadId.make("thread-interleave-clear-before");
        yield* hInterleaveBefore.createThread({
          threadId: threadInterleaveBefore,
          prismRole: "promachos",
        });
        const startInterleaveBefore = yield* hInterleaveBefore.voice.startVoiceCall(
          sInterleaveBefore,
          { threadId: threadInterleaveBefore },
        );
        const clientInterleaveBefore = yield* connectClientVoiceWs(
          `${hInterleaveBefore.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startInterleaveBefore.token)}`,
        );
        const connInterleaveBefore = yield* hInterleaveBefore.fakeGemini.nextConnection;
        yield* Deferred.await(connInterleaveBefore.setupDeferred);
        yield* takeMatchingFrame(
          clientInterleaveBefore.jsonFrames,
          (frame) => frame.type === "ready",
        );

        yield* connInterleaveBefore.sendJson({
          serverContent: {
            inputTranscription: { text: "PARTIAL_INTERLEAVED ", finished: false },
          },
        });
        yield* Deferred.await(beforeQueryEntered);

        const interleaveBeforeUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 45, 0));
        const interleaveBeforeRunId = RunId.make("run-interleave-before-1");
        yield* hInterleaveBefore.eventSink.write({
          events: [
            {
              id: yield* hInterleaveBefore.ids.allocate.event({
                threadId: threadInterleaveBefore,
                commandId: CommandId.make("interleave-before:run1"),
              }),
              type: "run.created",
              threadId: threadInterleaveBefore,
              runId: interleaveBeforeRunId,
              occurredAt: interleaveBeforeUtc,
              payload: {
                id: interleaveBeforeRunId,
                threadId: threadInterleaveBefore,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-interleave-before-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-interleave-before-1"),
                rootNodeId: NodeId.make("node-interleave-before-1"),
                activeAttemptId: null,
                requestedAt: interleaveBeforeUtc,
                startedAt: interleaveBeforeUtc,
                completedAt: interleaveBeforeUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });
        yield* Deferred.succeed(beforeQueryRelease, undefined);
        yield* takeMatchingFrame(
          clientInterleaveBefore.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        yield* connInterleaveBefore.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_INTERLEAVED_FINAL", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientInterleaveBefore.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === true,
        );
        yield* clientInterleaveBefore.sendJson({ type: "hangup" });
        yield* Deferred.await(clientInterleaveBefore.closed);

        const interleaveBeforeProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hInterleaveBefore.voiceStore),
          {
            threadId: threadInterleaveBefore,
            providerThreadId: ProviderThreadId.make("pt-after-interleave-before"),
            nativeThreadId: "native-after-interleave-before",
          },
        );
        assert.deepEqual(interleaveBeforeProviderCtx.callIds, [startInterleaveBefore.callId]);
        assert.include(
          interleaveBeforeProviderCtx.entries[0]!.text,
          "POST_CLEAR_INTERLEAVED_FINAL",
        );

        const afterQueryEntered = yield* Deferred.make<void>();
        const afterQueryRelease = yield* Deferred.make<void>();
        let afterQueryCalls = 0;
        const hInterleaveAfter = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) =>
              Effect.gen(function* () {
                afterQueryCalls += 1;
                const pos = yield* base.getThreadContextPosition(tid, maxOrdinal);
                if (afterQueryCalls === 2) {
                  yield* Deferred.succeed(afterQueryEntered, undefined);
                  yield* Deferred.await(afterQueryRelease);
                }
                return pos;
              }),
          }),
        });
        const sInterleaveAfter = yield* hInterleaveAfter.issueAuthSession(
          AuthStandardClientScopes,
          "interleave-after",
        );
        const threadInterleaveAfter = ThreadId.make("thread-interleave-clear-after");
        yield* hInterleaveAfter.createThread({
          threadId: threadInterleaveAfter,
          prismRole: "promachos",
        });
        const startInterleaveAfter = yield* hInterleaveAfter.voice.startVoiceCall(
          sInterleaveAfter,
          { threadId: threadInterleaveAfter },
        );
        const clientInterleaveAfter = yield* connectClientVoiceWs(
          `${hInterleaveAfter.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startInterleaveAfter.token)}`,
        );
        const connInterleaveAfter = yield* hInterleaveAfter.fakeGemini.nextConnection;
        yield* Deferred.await(connInterleaveAfter.setupDeferred);
        yield* takeMatchingFrame(
          clientInterleaveAfter.jsonFrames,
          (frame) => frame.type === "ready",
        );

        yield* connInterleaveAfter.sendJson({
          serverContent: {
            inputTranscription: { text: "PRE_CLEAR_SNAPSHOT_PREFIX", finished: false },
          },
        });
        yield* Deferred.await(afterQueryEntered);

        const interleaveAfterUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 50, 0));
        const interleaveAfterRunId = RunId.make("run-interleave-after-1");
        yield* hInterleaveAfter.eventSink.write({
          events: [
            {
              id: yield* hInterleaveAfter.ids.allocate.event({
                threadId: threadInterleaveAfter,
                commandId: CommandId.make("interleave-after:run1"),
              }),
              type: "run.created",
              threadId: threadInterleaveAfter,
              runId: interleaveAfterRunId,
              occurredAt: interleaveAfterUtc,
              payload: {
                id: interleaveAfterRunId,
                threadId: threadInterleaveAfter,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-interleave-after-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-interleave-after-1"),
                rootNodeId: NodeId.make("node-interleave-after-1"),
                activeAttemptId: null,
                requestedAt: interleaveAfterUtc,
                startedAt: interleaveAfterUtc,
                completedAt: interleaveAfterUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });
        yield* Deferred.succeed(afterQueryRelease, undefined);
        yield* takeMatchingFrame(
          clientInterleaveAfter.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        yield* connInterleaveAfter.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_AFTER_SNAPSHOT_FACT", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientInterleaveAfter.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === true &&
            frame.text === "POST_CLEAR_AFTER_SNAPSHOT_FACT",
        );
        yield* clientInterleaveAfter.sendJson({ type: "hangup" });
        yield* Deferred.await(clientInterleaveAfter.closed);

        const interleaveAfterProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hInterleaveAfter.voiceStore),
          {
            threadId: threadInterleaveAfter,
            providerThreadId: ProviderThreadId.make("pt-after-interleave-after"),
            nativeThreadId: "native-after-interleave-after",
          },
        );
        assert.deepEqual(interleaveAfterProviderCtx.callIds, [startInterleaveAfter.callId]);
        assert.include(interleaveAfterProviderCtx.entries[0]!.text, 'Voice call "Voice chat"');
        assert.include(
          interleaveAfterProviderCtx.entries[0]!.text,
          "POST_CLEAR_AFTER_SNAPSHOT_FACT",
        );
        assert.notInclude(interleaveAfterProviderCtx.entries[0]!.text, "PRE_CLEAR_SNAPSHOT_PREFIX");

        // 11. Round 9 #1: pre-clear speech during a getThreadContextPosition outage (completed and
        // partial) emits transcript_persistence_failed (no final: true), never merges or promotes
        // across /clear on recovery, stays excluded from post-clear forProvider, and stays in receipt.
        let failPreClearOutage = false;
        const hPreClearOutage = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) => {
              if (failPreClearOutage) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "getThreadContextPosition",
                    cause: new Error("SQLITE_BUSY: pre-clear position outage"),
                  }),
                );
              }
              return base.getThreadContextPosition(tid, maxOrdinal);
            },
          }),
        });
        const sPreClearOutage = yield* hPreClearOutage.issueAuthSession(
          AuthStandardClientScopes,
          "pre-clear-outage",
        );
        const threadPreClearOutage = ThreadId.make("thread-pre-clear-outage");
        yield* hPreClearOutage.createThread({
          threadId: threadPreClearOutage,
          prismRole: "promachos",
        });
        const startPreClearOutage = yield* hPreClearOutage.voice.startVoiceCall(sPreClearOutage, {
          threadId: threadPreClearOutage,
        });
        const clientPreClearOutage = yield* connectClientVoiceWs(
          `${hPreClearOutage.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startPreClearOutage.token)}`,
        );
        const connPreClearOutage = yield* hPreClearOutage.fakeGemini.nextConnection;
        yield* Deferred.await(connPreClearOutage.setupDeferred);
        yield* takeMatchingFrame(
          clientPreClearOutage.jsonFrames,
          (frame) => frame.type === "ready",
        );

        failPreClearOutage = true;
        yield* connPreClearOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "PRE_CLEAR_OUTAGE_COMPLETED", finished: true },
          },
        });
        const completedOutageFrames: Array<Record<string, unknown>> = [];
        for (;;) {
          const frame = yield* Queue.take(clientPreClearOutage.jsonFrames);
          completedOutageFrames.push(frame);
          if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
            break;
          }
        }
        assert.isFalse(
          completedOutageFrames.some(
            (frame) =>
              frame.type === "transcript" &&
              frame.final === true &&
              typeof frame.text === "string" &&
              frame.text.includes("PRE_CLEAR_OUTAGE_COMPLETED"),
          ),
        );

        yield* connPreClearOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "PRE_CLEAR_OUTAGE_PARTIAL", finished: false },
          },
        });
        yield* takeMatchingFrame(
          clientPreClearOutage.jsonFrames,
          (frame) => frame.type === "transcript" && frame.final === false,
        );

        const preClearOutageUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 20, 55, 0));
        const preClearOutageRunId = RunId.make("run-pre-clear-outage-1");
        yield* hPreClearOutage.eventSink.write({
          events: [
            {
              id: yield* hPreClearOutage.ids.allocate.event({
                threadId: threadPreClearOutage,
                commandId: CommandId.make("pre-clear-outage:run1"),
              }),
              type: "run.created",
              threadId: threadPreClearOutage,
              runId: preClearOutageRunId,
              occurredAt: preClearOutageUtc,
              payload: {
                id: preClearOutageRunId,
                threadId: threadPreClearOutage,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-pre-clear-outage-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-pre-clear-outage-1"),
                rootNodeId: NodeId.make("node-pre-clear-outage-1"),
                activeAttemptId: null,
                requestedAt: preClearOutageUtc,
                startedAt: preClearOutageUtc,
                completedAt: preClearOutageUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        failPreClearOutage = false;
        yield* connPreClearOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_KNOWN_AFTER_OUTAGE", finished: true },
          },
        });
        const postOutageFrames: Array<Record<string, unknown>> = [];
        for (;;) {
          const frame = yield* Queue.take(clientPreClearOutage.jsonFrames);
          postOutageFrames.push(frame);
          if (
            frame.type === "transcript" &&
            frame.final === true &&
            frame.text === "POST_CLEAR_KNOWN_AFTER_OUTAGE"
          ) {
            break;
          }
        }
        assert.isTrue(
          postOutageFrames.some(
            (frame) => frame.type === "error" && frame.code === "transcript_persistence_failed",
          ),
        );
        assert.isFalse(
          postOutageFrames.some(
            (frame) =>
              frame.type === "transcript" &&
              frame.final === true &&
              typeof frame.text === "string" &&
              frame.text.includes("PRE_CLEAR_OUTAGE_PARTIAL"),
          ),
        );

        yield* clientPreClearOutage.sendJson({ type: "hangup" });
        yield* Deferred.await(clientPreClearOutage.closed);

        const preClearOutageTranscript = yield* hPreClearOutage.voice.getVoiceCallTranscript(
          sPreClearOutage,
          {
            threadId: threadPreClearOutage,
            callId: startPreClearOutage.callId,
          },
        );
        assert.equal(preClearOutageTranscript.entries.length, 3);
        assert.equal(preClearOutageTranscript.entries[0]!.text, "PRE_CLEAR_OUTAGE_COMPLETED");
        assert.isNull(preClearOutageTranscript.entries[0]!.freshContextOrdinal);
        assert.equal(preClearOutageTranscript.entries[1]!.text, "PRE_CLEAR_OUTAGE_PARTIAL");
        assert.isNull(preClearOutageTranscript.entries[1]!.freshContextOrdinal);
        assert.equal(preClearOutageTranscript.entries[2]!.text, "POST_CLEAR_KNOWN_AFTER_OUTAGE");
        assert.equal(preClearOutageTranscript.entries[2]!.freshContextOrdinal, 1);

        const preClearOutageProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hPreClearOutage.voiceStore),
          {
            threadId: threadPreClearOutage,
            providerThreadId: ProviderThreadId.make("pt-after-pre-clear-outage"),
            nativeThreadId: "native-after-pre-clear-outage",
          },
        );
        assert.deepEqual(preClearOutageProviderCtx.callIds, [startPreClearOutage.callId]);
        assert.include(preClearOutageProviderCtx.entries[0]!.text, 'Voice call "Voice chat"');
        assert.include(preClearOutageProviderCtx.entries[0]!.text, "POST_CLEAR_KNOWN_AFTER_OUTAGE");
        assert.notInclude(preClearOutageProviderCtx.entries[0]!.text, "PRE_CLEAR_OUTAGE_COMPLETED");
        assert.notInclude(preClearOutageProviderCtx.entries[0]!.text, "PRE_CLEAR_OUTAGE_PARTIAL");

        // 12. Round 9 #2: known post-clear speech (freshContextOrdinal: 1) followed by a
        // getThreadContextPosition outage lasting through hangup MUST still persist call
        // freshContextOrdinal >= 1 so forProvider recovers/includes it after storage recovers.
        let failHangupOutage = false;
        const hHangupOutage = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) => {
              if (failHangupOutage) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "getThreadContextPosition",
                    cause: new Error("SQLITE_BUSY: hangup position outage"),
                  }),
                );
              }
              return base.getThreadContextPosition(tid, maxOrdinal);
            },
          }),
        });
        const sHangupOutage = yield* hHangupOutage.issueAuthSession(
          AuthStandardClientScopes,
          "hangup-outage",
        );
        const threadHangupOutage = ThreadId.make("thread-hangup-outage");
        yield* hHangupOutage.createThread({
          threadId: threadHangupOutage,
          prismRole: "promachos",
        });
        const startHangupOutage = yield* hHangupOutage.voice.startVoiceCall(sHangupOutage, {
          threadId: threadHangupOutage,
        });
        const clientHangupOutage = yield* connectClientVoiceWs(
          `${hHangupOutage.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startHangupOutage.token)}`,
        );
        const connHangupOutage = yield* hHangupOutage.fakeGemini.nextConnection;
        yield* Deferred.await(connHangupOutage.setupDeferred);
        yield* takeMatchingFrame(clientHangupOutage.jsonFrames, (frame) => frame.type === "ready");

        const hangupClearUtc = DateTime.makeUnsafe(Date.UTC(2026, 11, 9, 21, 0, 0));
        const hangupClearRunId = RunId.make("run-hangup-outage-1");
        yield* hHangupOutage.eventSink.write({
          events: [
            {
              id: yield* hHangupOutage.ids.allocate.event({
                threadId: threadHangupOutage,
                commandId: CommandId.make("hangup-outage:run1"),
              }),
              type: "run.created",
              threadId: threadHangupOutage,
              runId: hangupClearRunId,
              occurredAt: hangupClearUtc,
              payload: {
                id: hangupClearRunId,
                threadId: threadHangupOutage,
                ordinal: 1,
                status: "completed",
                userMessageId: MessageId.make("msg-hangup-outage-1"),
                modelSelection: {
                  instanceId: ProviderInstanceId.make("codex"),
                  model: "gpt-5.4",
                },
                providerInstanceId: ProviderInstanceId.make("codex"),
                providerThreadId: ProviderThreadId.make("pt-hangup-outage-1"),
                rootNodeId: NodeId.make("node-hangup-outage-1"),
                activeAttemptId: null,
                requestedAt: hangupClearUtc,
                startedAt: hangupClearUtc,
                completedAt: hangupClearUtc,
                checkpointId: null,
                contextHandoffId: null,
                freshContext: true,
              },
            },
          ],
        });

        yield* connHangupOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "POST_CLEAR_SURVIVES_HANGUP_OUTAGE", finished: true },
          },
        });
        yield* takeMatchingFrame(
          clientHangupOutage.jsonFrames,
          (frame) =>
            frame.type === "transcript" &&
            frame.final === true &&
            frame.text === "POST_CLEAR_SURVIVES_HANGUP_OUTAGE",
        );

        failHangupOutage = true;
        yield* clientHangupOutage.sendJson({ type: "hangup" });
        yield* Deferred.await(clientHangupOutage.closed);
        failHangupOutage = false;

        const hangupOutageTranscript = yield* hHangupOutage.voice.getVoiceCallTranscript(
          sHangupOutage,
          {
            threadId: threadHangupOutage,
            callId: startHangupOutage.callId,
          },
        );
        assert.isTrue((hangupOutageTranscript.freshContextOrdinal ?? 0) >= 1);
        assert.equal(hangupOutageTranscript.entries.length, 1);
        assert.equal(hangupOutageTranscript.entries[0]!.freshContextOrdinal, 1);

        const hangupOutageProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hHangupOutage.voiceStore),
          {
            threadId: threadHangupOutage,
            providerThreadId: ProviderThreadId.make("pt-after-hangup-outage"),
            nativeThreadId: "native-after-hangup-outage",
          },
        );
        assert.deepEqual(hangupOutageProviderCtx.callIds, [startHangupOutage.callId]);
        assert.include(
          hangupOutageProviderCtx.entries[0]!.text,
          "POST_CLEAR_SURVIVES_HANGUP_OUTAGE",
        );

        // 13. Round 9 #3: outage speech (freshContextOrdinal: null) on a thread with NO manual
        // /clear (minOrdinal === 0) MUST still be included in forProvider.
        let failNoClearOutage = false;
        let failNoClearCheckpoint = false;
        const hNoClearOutage = yield* makeHarness({
          wrapVoiceStore: (base) => ({
            ...base,
            getThreadContextPosition: (tid, maxOrdinal) => {
              if (failNoClearOutage) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "getThreadContextPosition",
                    cause: new Error("SQLITE_BUSY: no-clear outage"),
                  }),
                );
              }
              return base.getThreadContextPosition(tid, maxOrdinal);
            },
            checkpointEntries: (input) => {
              if (failNoClearCheckpoint) {
                return Effect.fail(
                  new PromachosVoiceStore.PromachosVoiceStoreError({
                    operation: "checkpointEntries",
                    cause: new Error("SQLITE_BUSY: no-clear checkpoint outage"),
                  }),
                );
              }
              return base.checkpointEntries(input);
            },
          }),
        });
        const sNoClearOutage = yield* hNoClearOutage.issueAuthSession(
          AuthStandardClientScopes,
          "no-clear-outage",
        );
        const threadNoClearOutage = ThreadId.make("thread-no-clear-outage");
        yield* hNoClearOutage.createThread({
          threadId: threadNoClearOutage,
          prismRole: "promachos",
        });
        const startNoClearOutage = yield* hNoClearOutage.voice.startVoiceCall(sNoClearOutage, {
          threadId: threadNoClearOutage,
        });
        const clientNoClearOutage = yield* connectClientVoiceWs(
          `${hNoClearOutage.wsOrigin}${PROMACHOS_VOICE_WS_PATH}?token=${encodeURIComponent(startNoClearOutage.token)}`,
        );
        const connNoClearOutage = yield* hNoClearOutage.fakeGemini.nextConnection;
        yield* Deferred.await(connNoClearOutage.setupDeferred);
        yield* takeMatchingFrame(clientNoClearOutage.jsonFrames, (frame) => frame.type === "ready");

        // Outcome A: position read fails + checkpoint succeeds -> reports saved without confirmation.
        failNoClearOutage = true;
        failNoClearCheckpoint = false;
        yield* connNoClearOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "OUTAGE_SPEECH_NO_CLEAR", finished: true },
          },
        });
        const noClearOutageFrames: Array<Record<string, unknown>> = [];
        for (;;) {
          const frame = yield* Queue.take(clientNoClearOutage.jsonFrames);
          noClearOutageFrames.push(frame);
          if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
            break;
          }
        }
        assert.isFalse(
          noClearOutageFrames.some(
            (frame) =>
              frame.type === "transcript" &&
              frame.final === true &&
              typeof frame.text === "string" &&
              frame.text.includes("OUTAGE_SPEECH_NO_CLEAR"),
          ),
        );
        const savedOutageErr = noClearOutageFrames.find(
          (frame) => frame.type === "error" && frame.code === "transcript_persistence_failed",
        );
        assert.equal(
          savedOutageErr?.message,
          "Transcript entry saved without context boundary confirmation.",
        );

        // Outcome B: position read fails + checkpoint fails -> reports pending in memory, never saved.
        failNoClearCheckpoint = true;
        yield* connNoClearOutage.sendJson({
          serverContent: {
            inputTranscription: { text: "OUTAGE_SPEECH_PENDING_IN_MEMORY", finished: true },
          },
        });
        const pendingOutageFrames: Array<Record<string, unknown>> = [];
        for (;;) {
          const frame = yield* Queue.take(clientNoClearOutage.jsonFrames);
          pendingOutageFrames.push(frame);
          if (frame.type === "error" && frame.code === "transcript_persistence_failed") {
            break;
          }
        }
        assert.isFalse(
          pendingOutageFrames.some(
            (frame) =>
              frame.type === "transcript" &&
              frame.final === true &&
              typeof frame.text === "string" &&
              frame.text.includes("OUTAGE_SPEECH_PENDING_IN_MEMORY"),
          ),
        );
        const pendingOutageErr = pendingOutageFrames.find(
          (frame) => frame.type === "error" && frame.code === "transcript_persistence_failed",
        );
        assert.equal(
          pendingOutageErr?.message,
          "Transcript entry could not be persisted yet; still pending in memory.",
        );

        failNoClearOutage = false;
        failNoClearCheckpoint = false;
        yield* clientNoClearOutage.sendJson({ type: "hangup" });
        yield* Deferred.await(clientNoClearOutage.closed);

        const noClearOutageTranscript = yield* hNoClearOutage.voice.getVoiceCallTranscript(
          sNoClearOutage,
          {
            threadId: threadNoClearOutage,
            callId: startNoClearOutage.callId,
          },
        );
        assert.equal(noClearOutageTranscript.entries.length, 2);
        assert.equal(noClearOutageTranscript.entries[0]!.text, "OUTAGE_SPEECH_NO_CLEAR");
        assert.isNull(noClearOutageTranscript.entries[0]!.freshContextOrdinal);
        assert.equal(noClearOutageTranscript.entries[1]!.text, "OUTAGE_SPEECH_PENDING_IN_MEMORY");
        assert.isNull(noClearOutageTranscript.entries[1]!.freshContextOrdinal);

        const noClearOutageProviderCtx = yield* PromachosVoiceStore.forProvider(
          Option.some(hNoClearOutage.voiceStore),
          {
            threadId: threadNoClearOutage,
            providerThreadId: ProviderThreadId.make("pt-after-no-clear-outage"),
            nativeThreadId: "native-after-no-clear-outage",
          },
        );
        assert.deepEqual(noClearOutageProviderCtx.callIds, [startNoClearOutage.callId]);
        assert.include(noClearOutageProviderCtx.entries[0]!.text, "OUTAGE_SPEECH_NO_CLEAR");
        assert.include(
          noClearOutageProviderCtx.entries[0]!.text,
          "OUTAGE_SPEECH_PENDING_IN_MEMORY",
        );
      }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
  );
});
