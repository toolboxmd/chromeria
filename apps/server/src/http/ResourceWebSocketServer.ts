import { PROMACHOS_VOICE_WS_PATH } from "@t3tools/contracts/promachosVoice";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as HttpServer from "effect/http/HttpServer";
import type * as HttpMiddleware from "effect/http/HttpMiddleware";
import type * as HttpServerResponse from "effect/http/HttpServerResponse";

const RESOURCE_MAX_PAYLOAD = 8 * 1024 * 1024;
const PROMACHOS_VOICE_MAX_PAYLOAD = 1024 * 1024;

// This chooses a parser, never authorization. Include malformed resource suffixes
// so they cannot reach the larger RPC parser before the actual router refuses them.
const classifyUpgrade = (url: string | undefined): "ordinary" | "resource" | "promachos-voice" => {
  try {
    const path = decodeURIComponent(new URL(url ?? "/", "http://resource.invalid").pathname);
    if (path === PROMACHOS_VOICE_WS_PATH) return "promachos-voice";
    if (path.startsWith("/api/device-hub") || path.startsWith("/api/preview-stream")) {
      return "resource";
    }
    return "ordinary";
  } catch {
    // Malformed request targets never need the larger RPC parser.
    return "resource";
  }
};

const make = Effect.fn("ResourceWebSocketServer.make")(function* (
  evaluate: Parameters<typeof NodeHttpServer.make>[0],
  options: NodeHttpServer.Options,
) {
  const server = evaluate();
  const native = yield* NodeHttpServer.make(() => server, options);
  const serve = Effect.fn("ResourceWebSocketServer.serve")(function* <E, R>(
    app: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
    middleware?: HttpMiddleware.HttpMiddleware,
  ) {
    const serveScope = yield* Effect.scope;
    const scope = Scope.forkUnsafe(serveScope, "parallel");
    const websocketServer = (kind: "ordinary" | "resource" | "promachos-voice") =>
      Effect.acquireRelease(
        Effect.sync(
          () =>
            new NodeWS.WebSocketServer({
              ...options.websocket,
              ...(kind === "resource" ? { maxPayload: RESOURCE_MAX_PAYLOAD } : {}),
              ...(kind === "promachos-voice"
                ? { perMessageDeflate: false, maxPayload: PROMACHOS_VOICE_MAX_PAYLOAD }
                : {}),
              noServer: true,
            }),
        ),
        (wss) =>
          Effect.callback<void>((resume) => {
            for (const client of wss.clients) client.terminate();
            wss.close(() => resume(Effect.void));
          }),
      );
    const ordinary = yield* websocketServer("ordinary");
    const resource = yield* websocketServer("resource");
    const promachosVoice = yield* websocketServer("promachos-voice");
    const handler = yield* NodeHttpServer.makeHandler<
      R,
      E,
      Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>
    >(app, { middleware, scope });
    const ordinaryUpgrade = yield* NodeHttpServer.makeUpgradeHandler<
      R,
      E,
      Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>
    >(Effect.succeed(ordinary), app, { middleware, scope });
    const resourceUpgrade = yield* NodeHttpServer.makeUpgradeHandler<
      R,
      E,
      Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>
    >(Effect.succeed(resource), app, { middleware, scope });
    const promachosVoiceUpgrade = yield* NodeHttpServer.makeUpgradeHandler<
      R,
      E,
      Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>
    >(Effect.succeed(promachosVoice), app, { middleware, scope });
    const upgrade: typeof ordinaryUpgrade = (request, socket, head) => {
      const kind = classifyUpgrade(request.url);
      if (kind === "promachos-voice") return promachosVoiceUpgrade(request, socket, head);
      if (kind === "resource") return resourceUpgrade(request, socket, head);
      return ordinaryUpgrade(request, socket, head);
    };
    yield* Scope.addFinalizer(
      serveScope,
      Effect.suspend(() => {
        const shutdown = options.disablePreemptiveShutdown
          ? Effect.void
          : Effect.callback<void>((resume) => {
              if (!server.listening) return resume(Effect.void);
              server.close((error) => resume(error ? Effect.die(error) : Effect.void));
            }).pipe(
              Effect.timeoutOrElse({
                duration: options.gracefulShutdownTimeout ?? "20 seconds",
                orElse: () => Effect.void,
              }),
            );
        return shutdown.pipe(
          Effect.ensuring(
            Effect.sync(() => {
              server.off("request", handler);
              server.off("upgrade", upgrade);
            }),
          ),
        );
      }),
    );
    server.on("request", handler);
    server.on("upgrade", upgrade);
  });
  return HttpServer.make({ address: native.address, serve });
});

export const layer = (
  evaluate: Parameters<typeof NodeHttpServer.make>[0],
  options: NodeHttpServer.Options,
) =>
  Layer.mergeAll(
    Layer.effect(HttpServer.HttpServer, make(evaluate, options)),
    NodeHttpServer.layerHttpServices,
  );
