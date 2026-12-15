import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import type * as SqlClient from "effect/sql/SqlClient";
import * as PeerAuthority from "./PeerAuthority.ts";
import * as PeerNoticeDelivery from "./PeerNoticeDelivery.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { ProviderInstanceId, ProviderDriverKind, type ServerProvider } from "@t3tools/contracts";
import * as Providers from "../provider/ProviderRegistry.ts";
import * as Adapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import type * as Adapter from "@t3tools/provider-core/server/ProviderAdapter";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapter.ts";
import {
  EnvironmentHttpApi,
  EnvironmentId,
  type AuthMcpClientAccess,
  type ExecutionEnvironmentDescriptor,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as AuthHttp from "../auth/http.ts";
import * as McpOAuth from "../auth/McpOAuth.ts";
import * as McpOAuthHttp from "../auth/mcpOAuthHttp.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as CloudLink from "../cloud/CloudLink.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ServerHttp from "../http.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as McpSessionRegistryTestkit from "../mcp/McpSessionRegistry.testkit.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as PeerHttp from "./http.ts";
import * as PeerClientPairing from "./PeerClientPairing.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";

class PeerTestApi extends HttpApi.make("environment")
  .add(EnvironmentHttpApi.groups.metadata)
  .add(EnvironmentHttpApi.groups.mcpOAuth)
  .add(EnvironmentHttpApi.groups.peerLink) {}

const unusedCloudLink = (method: string) => () => Effect.die(`unused CloudLink.${method}`);

const layerUnlinkedCloudLink = Layer.succeed(
  CloudLink.CloudLink,
  CloudLink.CloudLink.of({
    linkProof: unusedCloudLink("linkProof"),
    applyRelayConfig: unusedCloudLink("applyRelayConfig"),
    linkState: () =>
      Effect.succeed({
        linked: false,
        cloudUserId: null,
        relayUrl: null,
        relayIssuer: null,
        publishAgentActivity: false,
      }),
    unlink: unusedCloudLink("unlink"),
    updatePreferences: unusedCloudLink("updatePreferences"),
    updateLiveActivityPreference: unusedCloudLink("updateLiveActivityPreference"),
    answerHealthRequest: unusedCloudLink("answerHealthRequest"),
    mintCredential: unusedCloudLink("mintCredential"),
    reconcileDesiredLinkIfStillDesired: unusedCloudLink("reconcileDesiredLinkIfStillDesired"),
    linkFromHostRequest: unusedCloudLink("linkFromHostRequest"),
    registerManagedTunnelRecovery: unusedCloudLink("registerManagedTunnelRecovery"),
    recoverManagedTunnel: unusedCloudLink("recoverManagedTunnel"),
    startManagedTunnelIfOriginConfirmed: unusedCloudLink("startManagedTunnelIfOriginConfirmed"),
    releaseManagedTunnelOnShutdown: unusedCloudLink("releaseManagedTunnelOnShutdown"),
  }),
);

export const descriptorOf = (
  environmentId: string,
  label: string,
  capabilities: Partial<ExecutionEnvironmentDescriptor["capabilities"]> = {},
): ExecutionEnvironmentDescriptor => ({
  environmentId: EnvironmentId.make(environmentId),
  label,
  platform: { os: "linux", arch: "x64" },
  serverVersion: "0.0.0-test",
  capabilities: {
    repositoryIdentity: true,
    mcpModeLimitHeader: true,
    linkFence: true,
    ...capabilities,
  },
});

/** An environment's own sessions and pairing links, on a database and secret store of its own. */
export const layerEnvironmentAuth = (prefix: string) =>
  EnvironmentAuth.layer.pipe(
    Layer.provide(ManagedPolicy.layerTest()),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provide(Sqlite.layerMemory),
    Layer.provideMerge(ServerSecretStore.layer),
    Layer.provideMerge(ServerEnvironment.layerIdentity),
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    Layer.fresh,
  );

interface ServePeerOptions<RoutesE, RoutesR> {
  readonly additionalRoutes?: Layer.Layer<never, RoutesE, RoutesR>;
  readonly persisted?: boolean;
  readonly settings?: ServerSettings.ServerSettingsService["Service"];
  readonly serverConfig?: ServerConfig.ServerConfig["Service"];
  readonly registry?: McpSessionRegistry.McpSessionRegistryShape;
  readonly controlStreamUnavailable?: boolean;
  readonly database?: Layer.Layer<SqlClient.SqlClient>;
  readonly secretStore?: ServerSecretStore.ServerSecretStore["Service"];
  readonly authorityServices?: Context.Context<PeerAuthority.PeerAuthority | PeerLinks.PeerLinks>;
  readonly authority?: {
    readonly projections: ProjectionStore.ProjectionStoreV2["Service"];
    readonly threads?: ThreadManagement.ThreadManagementService["Service"];
  };
  readonly scopeForThread?: McpSessionRegistry.McpSessionRegistryShape["scopeForThread"];
}

/**
 * The environment a link points at, as it runs: its descriptor, MCP OAuth,
 * and `/mcp` with `tools` behind the real client authenticator, on a real
 * socket. The descriptor can be swapped, as when its address comes to answer
 * as another environment, and every bearer it receives is recorded.
 */
export const servePeer = <E, R, RoutesE = never, RoutesR = never>(
  initial: ExecutionEnvironmentDescriptor,
  tools: Layer.Layer<never, E, R>,
  /** More of its HTTP routes, whose handlers get the same auth and settings, or fuller options. */
  routesOrOptions?: Layer.Layer<never, RoutesE, RoutesR> | ServePeerOptions<RoutesE, RoutesR>,
) =>
  Effect.gen(function* () {
    const isRoutes = (
      value: typeof routesOrOptions,
    ): value is Layer.Layer<never, RoutesE, RoutesR> => Layer.isLayer(value);
    const options: ServePeerOptions<RoutesE, RoutesR> | undefined = isRoutes(routesOrOptions)
      ? { additionalRoutes: routesOrOptions }
      : routesOrOptions;
    const descriptor = yield* Ref.make(initial);
    const bearers = yield* Ref.make<ReadonlyArray<string>>([]);
    const probes = yield* Ref.make(0);
    const asleep = yield* Ref.make(false);
    const unanswered = yield* Queue.unbounded<void>();
    const wake = yield* Deferred.make<void>();
    const savedPreviewTransport = yield* Ref.make<"supported" | "unsupported" | "unavailable">(
      "supported",
    );
    const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
      getEnvironmentId: Ref.get(descriptor).pipe(Effect.map((current) => current.environmentId)),
      getDescriptor: Ref.get(descriptor),
    });
    const authContext = yield* EnvironmentAuth.layer.pipe(
      Layer.provide(ManagedPolicy.layerTest()),
      Layer.provideMerge(
        options?.settings === undefined
          ? ServerSettings.layerTest()
          : Layer.succeed(ServerSettings.ServerSettingsService, options.settings),
      ),
      Layer.provideMerge(
        options?.database ??
          (options?.persisted === true ? Sqlite.layerConfig : Sqlite.layerMemory),
      ),
      Layer.provideMerge(
        options?.secretStore === undefined
          ? ServerSecretStore.layer
          : Layer.succeed(ServerSecretStore.ServerSecretStore, options.secretStore),
      ),
      Layer.provideMerge(ServerEnvironment.layerIdentity),
      Layer.provideMerge(
        options?.serverConfig === undefined
          ? ServerConfig.layerTest(process.cwd(), { prefix: "t3-peer-link-peer-" })
          : Layer.succeed(ServerConfig.ServerConfig, options.serverConfig),
      ),
      Layer.provideMerge(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer)),
      Layer.fresh,
      Layer.build,
    );
    const authorityContext =
      options?.authorityServices ??
      (options?.authority === undefined
        ? undefined
        : yield* Layer.mergeAll(
            PeerAuthority.layer,
            ...(options.authority.threads === undefined
              ? []
              : [
                  PeerNoticeDelivery.layer.pipe(
                    Layer.provide(
                      Layer.succeed(
                        ThreadManagement.ThreadManagementService,
                        options.authority.threads,
                      ),
                    ),
                  ),
                ]),
          ).pipe(
            Layer.provideMerge(PeerLinks.layer),
            Layer.provide(
              Layer.succeed(ProjectionStore.ProjectionStoreV2, options.authority.projections),
            ),
            Layer.provide(Layer.succeedContext(authContext)),
            Layer.provide(layerEnvironment),
            Layer.provide(FetchHttpClient.layer),
            Layer.fresh,
            Layer.build,
          ));
    const layerRecordBearers = HttpRouter.middleware(
      (httpEffect) =>
        Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          if (request.url === "/mcp/peer-control/saved-preview") {
            const transport = yield* Ref.get(savedPreviewTransport);
            if (transport !== "supported")
              return HttpServerResponse.empty({ status: transport === "unsupported" ? 404 : 503 });
          }
          if (
            options?.controlStreamUnavailable === true &&
            request.url === "/mcp/peer-control/stream"
          )
            return HttpServerResponse.empty({ status: 404 });
          if (request.url.startsWith("/.well-known/t3/environment")) {
            yield* Ref.update(probes, (count) => count + 1);
            if (yield* Ref.get(asleep)) {
              yield* Queue.offer(unanswered, undefined);
              yield* Deferred.await(wake);
              return yield* Effect.die("the peer was closed while asleep");
            }
          }
          const authorization = request.headers.authorization;
          if (authorization !== undefined) {
            yield* Ref.update(bearers, (seen) => [...seen, authorization]);
          }
          return yield* httpEffect;
        }),
      { global: true },
    );
    const layerRoutes = Layer.mergeAll(
      options?.additionalRoutes ?? Layer.empty,
      HttpApiBuilder.layer(PeerTestApi).pipe(
        Layer.provide(
          McpOAuthHttp.layer.pipe(
            Layer.provide(McpOAuth.layer),
            Layer.provide(layerUnlinkedCloudLink),
          ),
        ),
        Layer.provide(PeerHttp.layer.pipe(Layer.provide(PeerClientPairing.layerIssuer))),
        Layer.provide(ServerHttp.layerServerEnvironmentHttpApi),
        Layer.provide(AuthHttp.layerAuthenticatedAuth),
      ),
      McpHttpServer.layerMcpTransport(tools).pipe(
        Layer.provide(
          options?.registry !== undefined
            ? Layer.succeed(McpSessionRegistry.McpSessionRegistry, options.registry)
            : options?.scopeForThread === undefined
              ? McpSessionRegistryTestkit.layer
              : Layer.mock(McpSessionRegistry.McpSessionRegistry)({
                  resolve: () => Effect.undefined,
                  scopeForThread: options.scopeForThread,
                }),
        ),
        Layer.provide(McpOAuth.layerMcpClientAuthenticator),
      ),
    ).pipe(
      Layer.provide(layerRecordBearers),
      Layer.provide(Layer.succeedContext(authorityContext ?? Context.empty())),
      Layer.provide(layerEnvironment),
      Layer.provide(Layer.succeedContext(authContext)),
    );
    // Fresh, so the peer never shares a toolkit or MCP server with the
    // environment that links to it in the same test.
    yield* HttpRouter.serve(layerRoutes, { disableListenLog: true, disableLogger: true }).pipe(
      Layer.provide(Layer.succeedContext(authContext)),
      Layer.provide(Layer.succeedContext(authorityContext ?? Context.empty())),
      Layer.fresh,
      Layer.build,
    );
    // An unanswered request would hold the server open past the test.
    yield* Effect.addFinalizer(() => Deferred.succeed(wake, undefined));
    const address = (yield* HttpServer.HttpServer).address;
    if (address._tag === "UnixPathAddress") return yield* Effect.die("expected a TCP address");
    const url = `http://127.0.0.1:${address.port}`;
    const auth = Context.get(authContext, EnvironmentAuth.EnvironmentAuth);
    return {
      url,
      setSavedPreviewTransport: (mode: "supported" | "unsupported" | "unavailable") =>
        Ref.set(savedPreviewTransport, mode),
      auth,
      settings: Context.get(authContext, ServerSettings.ServerSettingsService),
      authorityContext,
      peerAuthority:
        authorityContext === undefined
          ? undefined
          : Context.get(authorityContext, PeerAuthority.PeerAuthority),
      peerLinks:
        authorityContext === undefined
          ? undefined
          : Context.get(authorityContext, PeerLinks.PeerLinks),
      baseDir: Context.get(authContext, ServerConfig.ServerConfig).baseDir,
      descriptor,
      bearers,
      /** How often its descriptor was asked for, as a probe of whether it answers. */
      probes,
      /** While set, its descriptor never answers, as a machine that is asleep. */
      asleep,
      /** One entry per descriptor request it left unanswered while asleep. */
      unanswered,
      /** The sessions linking created there, which its Connections lists. */
      linkedSessions: auth
        .listSessions()
        .pipe(
          Effect.map((sessions) =>
            sessions.filter((session) => session.client.label?.startsWith("T3 Code · ")),
          ),
        ),
    };
  });

export type ServedPeer = Effect.Success<ReturnType<typeof servePeer>>;

/**
 * The environment that links: its own database and secret store, reaching
 * peers over plain HTTP. Provide it to anything built on its links.
 */
export const layerLinkingEnvironment = <E = never>(
  descriptor: ExecutionEnvironmentDescriptor,
  secrets: typeof ServerSecretStore.layer = ServerSecretStore.layer,
  database: Layer.Layer<
    SqlClient.SqlClient,
    E | Layer.Error<typeof Sqlite.layerMemory>
  > = Sqlite.layerMemory,
  settings = ServerSettings.layerTest(),
) =>
  PeerMcpClient.layer.pipe(
    Layer.provideMerge(PeerLinks.layer),
    Layer.provideMerge(settings),
    Layer.provideMerge(database),
    Layer.provideMerge(secrets),
    Layer.provide(FetchHttpClient.layer),
    // Peers here are served on 127.0.0.1, so only `localhost` stands for this machine.
    Layer.provide(Layer.succeed(PeerLinks.LoopbackHost, (host) => host === "localhost")),
    // Services that act for this environment, such as delegation, name it too.
    Layer.provideMerge(
      Layer.succeed(ServerEnvironment.ServerEnvironment, {
        getEnvironmentId: Effect.succeed(descriptor.environmentId),
        getDescriptor: Effect.succeed(descriptor),
      }),
    ),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-peer-link-here-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    Layer.fresh,
  );

/** Links `links` to `peer` with a fresh pairing code from it. */
export const linkTo = (
  links: PeerLinks.PeerLinks["Service"],
  peer: ServedPeer,
  access: AuthMcpClientAccess = "auto",
) =>
  peer.auth
    .issuePairingCredential()
    .pipe(
      Effect.flatMap((pairing) =>
        links.link({ url: peer.url, pairingCode: pairing.credential, access }),
      ),
    );

/** Destination launch catalog, distinct from any source catalog. */
export const layerLaunchCatalog = Layer.mergeAll(
  Layer.mock(Adapters.ProviderAdapterRegistryV2)({
    get: (instanceId) =>
      instanceId !== "codex"
        ? Effect.fail(new Adapters.ProviderAdapterRegistryLookupError({ instanceId }))
        : Effect.succeed({
            instanceId,
            driver: ProviderDriverKind.make("codex"),
            getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () => Effect.die("The isolated catalog never starts a provider process"),
          } as Adapter.ProviderAdapter["Service"]),
    list: () => Effect.succeed([ProviderInstanceId.make("codex")]),
  }),
  Layer.mock(Providers.ProviderRegistry)({
    getProviders: Effect.succeed([
      {
        instanceId: ProviderInstanceId.make("codex"),
        driver: ProviderDriverKind.make("codex"),
        enabled: true,
        installed: true,
        version: "test",
        status: "ready",
        auth: { status: "authenticated" },
        checkedAt: "2026-10-14T00:00:00Z",
        skills: [],
        slashCommands: [],
        models: ["gpt-5", "gpt-5.4", "box-prism"].map((slug) => ({
          slug,
          name: slug,
          isCustom: false,
          capabilities: null,
        })),
      } satisfies ServerProvider,
    ]),
  }),
);
