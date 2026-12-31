import * as NodeHttpPlatform from "@effect/platform-node/NodeHttpPlatform";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { expect, it, vi } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthPreviewOperateScope,
  type AuthEnvironmentScope,
} from "@t3tools/contracts/auth";
import { AuthSessionId, EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PreviewViewerOpenInput } from "@t3tools/contracts/preview";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { PreviewViewers, clientHandlers, layerViewers, routeLayer } from "./ServerBrowserStream.ts";
import * as AuthSessions from "../persistence/AuthSessions.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";

const platformLayer = NodeHttpPlatform.layer.pipe(Layer.provideMerge(NodeServices.layer));

const makeAuth = (
  scopes: ReadonlyArray<AuthEnvironmentScope>,
  error?: EnvironmentAuth.ServerAuthCredentialError,
  awaitInvalidation?: SessionStore.SessionStore["Service"]["awaitInvalidation"],
) => {
  const requests: string[] = [];
  const ingress = Layer.mock(EnvironmentAuth.EnvironmentAuth, {
    authenticateWebSocketUpgrade: (request) => {
      requests.push(request.url);
      return error
        ? Effect.fail(error)
        : Effect.succeed({
            sessionId: AuthSessionId.make("stream-test"),
            subject: "stream-test",
            method: "bearer-access-token",
            scopes,
          });
    },
  });
  const nativeSession = Layer.effectDiscard(
    Effect.gen(function* () {
      const repository = yield* AuthSessions.AuthSessionRepository;
      const now = yield* DateTime.now;
      yield* repository.create({
        sessionId: AuthSessionId.make("stream-test"),
        subject: "stream-test",
        scopes,
        method: "bearer-access-token",
        client: {
          label: null,
          ipAddress: null,
          userAgent: null,
          deviceType: "unknown",
          os: null,
          browser: null,
        },
        issuedAt: now,
        expiresAt: DateTime.add(now, { hours: 1 }),
      });
    }),
  ).pipe(Layer.provideMerge(AuthSessions.layer.pipe(Layer.provide(Sqlite.layerMemory))));
  const layer = Layer.merge(ingress, nativeSession);
  // Only session-revocation tests mock the store; viewer tests provide their own.
  return {
    layer:
      awaitInvalidation === undefined
        ? layer
        : Layer.merge(
            layer,
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "test",
              legacyCookieName: undefined,
              awaitInvalidation,
            }),
          ),
    requests,
  };
};

it.effect.each([
  { destinationExpiry: "2036-04-07T00:04:00.000Z", expected: "2036-04-07T00:04:00.000Z" },
  { destinationExpiry: "2036-04-07T00:06:00.000Z", expected: "2036-04-07T00:05:00.000Z" },
])(
  "caps remote viewer renewal at the earlier ticket expiry (%s)",
  ({ destinationExpiry, expected }) =>
    Effect.gen(function* () {
      const sourceExpiry = DateTime.makeUnsafe("2036-04-07T00:05:00.000Z");
      const destination = EnvironmentId.make("destination");
      const input: PreviewViewerOpenInput = {
        resource: {
          type: "preview",
          environmentId: destination,
          threadId: ThreadId.make("thread"),
          tabId: "tab",
          serverEpoch: "epoch",
        },
        operation: "view",
      };
      let launchIdentity = "generation";
      const requests: PreviewViewerOpenInput[] = [];
      const services = yield* Layer.build(
        layerViewers.pipe(
          Layer.provide(makeAuth([AuthOrchestrationReadScope]).layer),
          Layer.provide(
            Layer.mock(ServerEnvironment.ServerEnvironment, {
              getEnvironmentId: Effect.succeed(EnvironmentId.make("source")),
            }),
          ),
          Layer.provide(
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "stream-test",
              legacyCookieName: undefined,
              issueViewerToken: ({ viewerId }) =>
                Effect.succeed({
                  viewerId: viewerId ?? "00000000-0000-0000-0000-000000000001",
                  token: viewerId === undefined ? "source-open" : "source-renewed",
                  expiresAt: sourceExpiry,
                }),
              awaitViewerInvalidation: () => Effect.never,
            }),
          ),
          Layer.provide(
            Layer.mock(PeerLinks.PeerLinks, {
              get: () =>
                Effect.succeedSome({
                  environmentId: destination,
                  label: "destination",
                  urls: ["https://destination.test"],
                  access: "full-access",
                  linkedAt: sourceExpiry,
                  expiresAt: sourceExpiry,
                  lastReachedAt: null,
                  lastError: null,
                  launchIdentity,
                }),
            }),
          ),
          Layer.provide(
            Layer.mock(PeerMcpClient.PeerMcpClient, {
              openPreviewViewer: ({ request }) =>
                Effect.sync(() => {
                  requests.push(request);
                  return {
                    origin: "https://destination.test",
                    access: {
                      viewerId: "00000000-0000-0000-0000-000000000002",
                      ticket: "destination-ticket",
                      expiresAt:
                        request.viewerId === undefined
                          ? "2036-04-07T00:03:00.000Z"
                          : destinationExpiry,
                      streamBasePath: "/api/preview-stream" as const,
                    },
                  };
                }),
              closePreviewViewer: () => Effect.succeed(true),
            }),
          ),
        ),
      );
      const viewers = Context.get(services, PreviewViewers);
      const session: EnvironmentAuth.AuthenticatedSession = {
        sessionId: AuthSessionId.make("stream-test"),
        subject: "stream-test",
        method: "bearer-access-token",
        scopes: [AuthOrchestrationReadScope],
      };
      const opened = yield* viewers.open(session, input);
      expect(opened.expiresAt).toBe("2036-04-07T00:03:00.000Z");
      const renewed = yield* viewers.open(session, { ...input, viewerId: opened.viewerId });
      expect(renewed).toEqual({
        viewerId: opened.viewerId,
        ticket: "source-renewed",
        expiresAt: expected,
        streamBasePath: "/api/preview-stream",
      });
      launchIdentity = "replacement";
      const replaced = yield* viewers
        .open(session, { ...input, viewerId: opened.viewerId })
        .pipe(Effect.flip);
      expect(replaced.code).toBe("capability_denied");
      expect(requests).toEqual([
        input,
        { ...input, viewerId: "00000000-0000-0000-0000-000000000002" },
      ]);
    }).pipe(Effect.scoped),
);

it.effect(
  "admits a linked viewer only on a matching thread and refuses control above its modes",
  () =>
    Effect.gen(function* () {
      const environmentId = EnvironmentId.make("destination");
      const threadId = ThreadId.make("thread");
      const services = yield* Layer.build(
        layerViewers.pipe(
          Layer.provide(makeAuth([AuthOrchestrationReadScope]).layer),
          Layer.provide(
            Layer.mock(ServerEnvironment.ServerEnvironment, {
              getEnvironmentId: Effect.succeed(environmentId),
            }),
          ),
          Layer.provide(
            Layer.mock(Threads.ThreadManagementService, {
              getThreadShell: (id) =>
                Effect.succeed({
                  ...liveThreadShell(id),
                  linkOrigin: { sessionId: "link", label: "source", access: "auto" as const },
                }),
            }),
          ),
          Layer.provide(
            Layer.mock(ServerBrowser.ServerBrowser, { authorizeViewer: () => Effect.void }),
          ),
          Layer.provide(
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "stream-test",
              legacyCookieName: undefined,
              issueViewerToken: () =>
                Effect.succeed({
                  viewerId: "viewer",
                  token: "ticket",
                  expiresAt: DateTime.makeUnsafe("2036-04-07T00:05:00.000Z"),
                }),
              awaitViewerInvalidation: () => Effect.never,
            }),
          ),
        ),
      );
      const viewers = Context.get(services, PreviewViewers);
      const accept = (sessionId: string, operation: "control" | "view") =>
        viewers.accept(
          {
            environmentId,
            thread: undefined,
            client: { sessionId, linked: true, label: "source", access: "auto" },
            peer: {
              environmentId: EnvironmentId.make("source"),
              generation: "generation",
              credentialIdentity: "identity",
            },
            capabilities: new Set(["orchestration"]),
            issuedAt: 0,
            requestNamespace: sessionId,
          },
          {
            resource: {
              type: "preview",
              environmentId,
              threadId,
              tabId: "tab",
              serverEpoch: "epoch",
            },
            operation,
          },
        );
      expect((yield* accept("other", "view").pipe(Effect.flip)).code).toBe("capability_denied");
      expect((yield* accept("link", "control").pipe(Effect.result))._tag).toBe("Failure");
      expect((yield* accept("link", "view")).viewerId).toBe("viewer");
    }).pipe(Effect.scoped),
);

type ViewerOpenRow = {
  readonly scopes?: ReadonlyArray<AuthEnvironmentScope>;
  readonly operation?: "view" | "control";
  readonly remote?: boolean;
  readonly browser?: boolean;
  readonly tabId?: string;
  readonly serverEpoch?: string;
  readonly tokenFails?: boolean;
  readonly peer?: "absent" | "unlinked" | OrchestratorMcpFailure["code"];
  readonly reason: "denied" | "unsupported" | "unavailable";
};

it.effect.each<[string, ViewerOpenRow]>([
  ["missing operate scope", { operation: "control", reason: "denied" }],
  ["viewer token refused", { tokenFails: true, reason: "denied" }],
  ["unlinked environment", { remote: true, peer: "unlinked", reason: "denied" }],
  ["peer refusal", { remote: true, peer: "capability_denied", reason: "denied" }],
  ["no server browser", { browser: false, reason: "unsupported" }],
  ["no peer support", { remote: true, peer: "absent", reason: "unsupported" }],
  ["missing tab", { tabId: "tab_9_current", reason: "unavailable" }],
  ["tab from an earlier server run", { serverEpoch: "earlier", reason: "unavailable" }],
  ["missing tab on the peer", { remote: true, peer: "session_unavailable", reason: "unavailable" }],
  [
    "peer unreachable, gateway 5xx or invalid reply",
    { remote: true, peer: "orchestration_error", reason: "unavailable" },
  ],
])("previewViewerOpen reports %s as its reason", ([, row]) =>
  Effect.gen(function* () {
    const here = EnvironmentId.make("here");
    const there = EnvironmentId.make("there");
    const linkedAt = DateTime.makeUnsafe("2036-04-07T00:00:00.000Z");
    const peer = row.peer;
    const peers =
      peer === undefined || peer === "absent"
        ? Layer.empty
        : Layer.mergeAll(
            Layer.mock(PeerLinks.PeerLinks, {
              get: () =>
                peer === "unlinked"
                  ? Effect.succeedNone
                  : Effect.succeedSome({
                      environmentId: there,
                      label: "there",
                      urls: ["https://there.test"],
                      access: "full-access",
                      linkedAt,
                      expiresAt: linkedAt,
                      lastReachedAt: null,
                      lastError: null,
                      launchIdentity: "generation",
                    }),
            }),
            Layer.mock(PeerMcpClient.PeerMcpClient, {
              openPreviewViewer: () =>
                Effect.fail(
                  new OrchestratorMcpFailure({
                    code: peer === "unlinked" ? "orchestration_error" : peer,
                    message: "refused",
                  }),
                ),
            }),
          );
    const services = yield* Layer.build(
      layerViewers.pipe(
        Layer.provide(makeAuth(row.scopes ?? [AuthOrchestrationReadScope]).layer),
        Layer.provide(
          Layer.mock(ServerEnvironment.ServerEnvironment, {
            getEnvironmentId: Effect.succeed(here),
          }),
        ),
        Layer.provide(
          Layer.mock(SessionStore.SessionStore, {
            cookieName: "stream-test",
            legacyCookieName: undefined,
            issueViewerToken: () =>
              row.tokenFails
                ? Effect.fail(
                    new SessionStore.SessionTokenRevokedError({
                      sessionId: AuthSessionId.make("stream-test"),
                      revokedAt: linkedAt,
                    }),
                  )
                : Effect.die("unused"),
          }),
        ),
        Layer.provide(
          row.browser === false
            ? Layer.empty
            : Layer.mock(ServerBrowser.ServerBrowser, {
                authorizeViewer: (resource) =>
                  resource.tabId === "tab_1_current" && resource.serverEpoch === "current"
                    ? Effect.void
                    : Effect.fail(
                        new ServerBrowser.ServerBrowserTabNotFoundError({
                          threadId: resource.threadId,
                          tabId: resource.tabId,
                        }),
                      ),
              }),
        ),
        Layer.provide(peers),
      ),
    );
    const handlers = clientHandlers(
      {
        sessionId: AuthSessionId.make("stream-test"),
        subject: "stream-test",
        method: "bearer-access-token",
        scopes: row.scopes ?? [AuthOrchestrationReadScope],
      },
      Context.get(services, PreviewViewers),
    );
    const error = yield* handlers[WS_METHODS.previewViewerOpen]({
      resource: {
        type: "preview",
        environmentId: row.remote ? there : here,
        threadId: ThreadId.make("thread"),
        tabId: row.tabId ?? "tab_1_current",
        serverEpoch: row.serverEpoch ?? "current",
      },
      operation: row.operation ?? "view",
    }).pipe(Effect.flip);
    expect(error.reason).toBe(row.reason);
  }).pipe(Effect.scoped),
);

it.live.each(["closing", "open"] as const)(
  "keeps the peer close owner when a send fails on a %s socket",
  (state) => {
    let releaseSend: (() => void) | undefined;
    let releaseClose: (() => void) | undefined;
    let gating = true;
    const releaseGates = () => {
      gating = false;
      releaseSend?.();
      releaseClose?.();
    };
    return Effect.gen(function* () {
      const peer = yield* Effect.acquireRelease(
        Effect.sync(() => new NodeWS.WebSocketServer({ host: "127.0.0.1", port: 0 })),
        (server) =>
          Effect.promise(
            () =>
              new Promise<void>((resolve) => {
                for (const client of server.clients) client.terminate();
                server.close(() => resolve());
              }),
          ),
      );
      if (!peer.address())
        yield* Effect.promise(
          () => new Promise<void>((resolve) => peer.once("listening", resolve)),
        );
      const address = peer.address();
      if (typeof address !== "object" || address === null) throw new Error("Missing peer port");
      const peerOrigin = `http://127.0.0.1:${address.port}`;
      const peerSocketOrigin = peerOrigin.replace(/^http/, "ws");
      peer.on("connection", (socket) => {
        socket.send("ready");
        if (state === "closing")
          socket.once("message", () => socket.close(1013, "browser input backlog"));
      });
      let sendFailureState: number | undefined;
      let closedWriteCause: unknown;
      let peerCloseCode: number | undefined;
      const originalSend = NodeWS.WebSocket.prototype.send;
      const originalEmit = NodeWS.WebSocket.prototype.emit;
      yield* Effect.acquireRelease(
        Effect.sync(() =>
          vi.spyOn(NodeWS.WebSocket.prototype, "send").mockImplementation(function (
            this: NodeWS.WebSocket,
            data,
            ...args
          ) {
            const callback = args.at(-1);
            if (
              gating &&
              this.url?.startsWith(peerSocketOrigin) &&
              typeof callback === "function"
            ) {
              args[args.length - 1] = (error) => {
                if (state === "open") {
                  sendFailureState = this.readyState;
                  callback(new Error("Open peer write failed"));
                } else if (data === JSON.stringify({ type: "text", text: "first" })) {
                  releaseSend = () => {
                    releaseSend = undefined;
                    callback(error);
                  };
                  if (releaseClose) releaseSend();
                } else {
                  sendFailureState = this.readyState;
                  closedWriteCause = error;
                  callback(error);
                  queueMicrotask(() => releaseClose?.());
                }
              };
            }
            return originalSend.call(this, data, ...args);
          }),
        ),
        (spy) => Effect.sync(() => spy.mockRestore()),
      );
      yield* Effect.acquireRelease(
        Effect.sync(() =>
          vi.spyOn(NodeWS.WebSocket.prototype, "emit").mockImplementation(function (
            this: NodeWS.WebSocket,
            event,
            ...args
          ) {
            if (
              gating &&
              state === "closing" &&
              this.url?.startsWith(peerSocketOrigin) &&
              event === "close"
            ) {
              peerCloseCode = args[0];
              releaseClose = () => {
                releaseClose = undefined;
                originalEmit.call(this, event, ...args);
              };
              releaseSend?.();
              return true;
            }
            return originalEmit.call(this, event, ...args);
          }),
        ),
        (spy) => Effect.sync(() => spy.mockRestore()),
      );
      const scopes = [AuthOrchestrationReadScope, AuthPreviewOperateScope];
      const expiresAt = DateTime.add(yield* DateTime.now, { hours: 1 });
      const services = yield* Layer.build(
        HttpRouter.serve(routeLayer.pipe(Layer.provide(platformLayer)), {
          disableListenLog: true,
        }).pipe(
          Layer.provideMerge(NodeHttpServer.layerTest),
          Layer.provide(makeAuth(scopes).layer),
          Layer.provide(
            Layer.mock(PreviewViewers, {
              resolve: () => Effect.succeed({ type: "peer", origin: peerOrigin, ticket: "peer" }),
            }),
          ),
          Layer.provide(
            Layer.mock(SessionStore.SessionStore, {
              cookieName: "stream-test",
              legacyCookieName: undefined,
              admitViewerToken: () =>
                Effect.succeed({
                  session: {
                    sessionId: AuthSessionId.make("stream-test"),
                    token: "test",
                    method: "bearer-access-token",
                    client: {
                      label: "Relay fixture",
                      deviceType: "unknown",
                    },
                    subject: "stream-test",
                    scopes,
                  },
                  viewerId: "viewer",
                  expiresAt,
                  resource: {
                    type: "preview",
                    environmentId: EnvironmentId.make("peer"),
                    threadId: ThreadId.make("thread"),
                    tabId: "tab",
                    serverEpoch: "epoch",
                  },
                  operation: "control",
                  generation: "generation",
                  recheck: Effect.void,
                }),
              awaitViewerInvalidation: () => Effect.never,
            }),
          ),
        ),
      );
      const origin = HttpServer.formatAddress(
        Context.get(services, HttpServer.HttpServer).address,
      ).replace(/^http/, "ws");
      const closed = Promise.withResolvers<number>();
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          const socket = new WebSocket(
            `${origin}/api/preview-stream/ws?threadId=thread&tabId=tab&viewerTicket=test`,
          );
          socket.addEventListener("error", () => closed.reject(new Error("Relay fixture failed")));
          socket.addEventListener("close", ({ code }) => closed.resolve(code), { once: true });
          socket.addEventListener(
            "message",
            () => {
              socket.send(JSON.stringify({ type: "text", text: "first" }));
              if (state === "closing")
                socket.send(JSON.stringify({ type: "text", text: "second" }));
            },
            { once: true },
          );
          return socket;
        }),
        (socket) => Effect.sync(() => socket.close()),
      );
      expect(yield* Effect.promise(() => closed.promise)).toBe(state === "closing" ? 1013 : 1011);
      expect(sendFailureState).toBe(
        state === "closing" ? NodeWS.WebSocket.CLOSED : NodeWS.WebSocket.OPEN,
      );
      if (state === "closing") {
        expect(peerCloseCode).toBe(1013);
        expect(closedWriteCause).toBeInstanceOf(Error);
      }
    }).pipe(Effect.ensuring(Effect.sync(releaseGates)), Effect.scoped);
  },
);
