import * as NodeHttpPlatform from "@effect/platform-node/NodeHttpPlatform";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { expect, it, vi } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthPreviewOperateScope,
  AuthSessionId,
  EnvironmentId,
  ThreadId,
  type PeerAuthorityEnvelope,
  type PreviewViewerOpenInput,
  PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE,
  PreviewStreamHostSetup,
  type AuthEnvironmentScope,
  OrchestratorMcpFailure,
  WS_METHODS,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import { HttpRouter, HttpServer } from "effect/http";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as PreviewBrowserHost from "./PreviewBrowserHost.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { PreviewViewers, clientHandlers, layerViewers, routeLayer } from "./ServerBrowserStream.ts";
import * as AuthSessions from "../persistence/AuthSessions.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerAuthority from "../peer/PeerAuthority.ts";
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

const mutations = [
  { type: "resize", width: 390, height: 844 },
  { type: "mouse", action: "down", x: 10, y: 10, button: "left", buttons: 1 },
  { type: "key", action: "down", key: "Enter" },
  { type: "text", text: "reader must not type" },
  { type: "wheel", deltaY: 100 },
  { type: "navigate", url: "https://example.com" },
  { type: "history", delta: -1 },
  { type: "reload" },
  { type: "stopLoading" },
  { type: "probe", x: 10, y: 10 },
  { type: "takeControl" },
  { type: "releaseControl" },
  { type: "dialog", accept: true },
  { type: "viewport", setting: { _tag: "fill" } },
];

it.effect.each([
  { destinationExpiry: "2036-04-07T00:04:00.000Z", expected: "2036-04-07T00:04:00.000Z" },
  { destinationExpiry: "2036-04-07T00:06:00.000Z", expected: "2036-04-07T00:05:00.000Z" },
])(
  "caps remote viewer renewal at the earlier ticket expiry (%s)",
  ({ destinationExpiry, expected }) =>
    Effect.gen(function* () {
      const sourceExpiry = DateTime.makeUnsafe("2036-04-07T00:05:00.000Z");
      const destination = EnvironmentId.make("destination");
      const envelope: PeerAuthorityEnvelope = {
        version: 1,
        environmentId: destination,
        generation: "generation",
        recordId: "record",
        actionId: "action",
        digest: "digest",
        route: [destination],
        descendant: false,
      };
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
            Layer.mock(PeerAuthority.PeerAuthority, {
              preparePreviewViewer: () => Effect.succeed(envelope),
              checkRecord: () => Effect.void,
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
                  launchIdentity: "generation",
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
      expect(requests).toEqual([
        input,
        { ...input, viewerId: "00000000-0000-0000-0000-000000000002" },
      ]);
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
            Layer.mock(PeerAuthority.PeerAuthority, {
              preparePreviewViewer: () =>
                Effect.succeed({
                  version: 1,
                  environmentId: there,
                  generation: "generation",
                  recordId: "record",
                  actionId: "action",
                  digest: "digest",
                  route: [there],
                  descendant: false,
                }),
            }),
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

it.live.each([
  { hasOperateScope: false, interactive: true },
  { hasOperateScope: true, interactive: true },
  { hasOperateScope: true, interactive: false },
])("streams frames and acks while gating page mutations (%s)", ({ hasOperateScope, interactive }) =>
  Effect.gen(function* () {
    const canOperate = hasOperateScope && interactive;
    const scopes = hasOperateScope
      ? [AuthOrchestrationReadScope, AuthPreviewOperateScope]
      : [AuthOrchestrationReadScope];
    const auth = makeAuth(scopes);
    const inputs: unknown[] = [];
    const attachments: Parameters<ServerBrowser.ServerBrowser["Service"]["attachViewer"]>[0][] = [];
    const delivered = Promise.withResolvers<void>();
    const frame = new Uint8Array([255, 216, 255, 217]);
    const output = yield* Queue.make<ServerBrowser.ServerBrowserViewerOutput>();
    yield* Queue.offer(output, { _tag: "viewport", width: 1280, height: 800 });
    yield* Queue.offerAll(output, [
      { _tag: "frame", data: frame, ack: Effect.void },
      { _tag: "frame", data: frame, ack: Effect.void },
    ]);
    const browser = ServerBrowser.ServerBrowser.of({
      mirrorCookies: () => Effect.void,
      mirrorResets: Stream.empty,
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: () => Effect.succeedNone,
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: (input) =>
        Effect.sync(() => {
          attachments.push(input);
          return {
            output,
            setPaused: () => Effect.void,
            setFrameCap: () => Effect.void,
            input: (message) =>
              Effect.sync(() => {
                if (inputs.push(message) > mutations.length) delivered.resolve();
              }),
            enqueueInput: (message) =>
              Effect.sync(() => {
                if (inputs.push(message) > mutations.length) delivered.resolve();
              }),
          };
        }),
    });
    const services = yield* Layer.build(
      HttpRouter.serve(
        routeLayer.pipe(
          Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
          Layer.provide(platformLayer),
        ),
        { disableListenLog: true },
      ).pipe(Layer.provideMerge(NodeHttpServer.layerTest), Layer.provide(auth.layer)),
    );
    const server = Context.get(services, HttpServer.HttpServer);
    const origin = HttpServer.formatAddress(server.address).replace(/^http/, "ws");
    const resource = `/api/preview-stream/ws?threadId=thread&tabId=tab&wsTicket=one-use-ticket${interactive ? "" : "&interactive=false"}`;
    const received = Promise.withResolvers<void>();
    const socket = yield* Effect.acquireRelease(
      Effect.sync(() => new WebSocket(`${origin}${resource}`)),
      (socket) => Effect.sync(() => socket.close()),
    );
    socket.binaryType = "arraybuffer";
    const viewports: unknown[] = [];
    const frames: Uint8Array[] = [];
    socket.addEventListener("error", () => received.reject(new Error("stream failed")));
    socket.addEventListener("close", (event) => {
      received.reject(new Error(`stream closed before frame: ${event.code} ${event.reason}`));
    });
    socket.addEventListener("message", (event) => {
      if (typeof event.data === "string") {
        viewports.push(JSON.parse(event.data));
        return;
      }
      const data = new Uint8Array(event.data as ArrayBuffer);
      // The empty message ahead of the first frame times the link; viewers only ack it.
      if (data.byteLength === 0) return socket.send(JSON.stringify({ type: "ack" }));
      frames.push(data);
      if (frames.length === 2) return received.resolve();
      for (const message of mutations) socket.send(JSON.stringify(message));
      socket.send("malformed input");
      socket.send(JSON.stringify({ type: "ack" }));
    });
    // The second frame waits for the ack that follows every mutation: a barrier without sleeps.
    yield* Effect.promise(() => received.promise);
    // Input is forked, so a viewer allowed to operate also waits for the last of it.
    if (canOperate) yield* Effect.promise(() => delivered.promise);
    expect(frames).toEqual([frame, frame]);
    expect(viewports).toEqual([
      { type: "frameCapSupported" },
      { type: "viewport", width: 1280, height: 800 },
    ]);
    expect(inputs).toEqual(canOperate ? [...mutations, null] : []);
    expect(
      attachments.map(
        ({ authorize: _authorize, resourceViewerId: _viewerId, disconnectReason, ...input }) => ({
          ...input,
          disconnectReason: disconnectReason?.(),
        }),
      ),
    ).toEqual([
      {
        threadId: "thread",
        tabId: "tab",
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
        canOperate,
        disconnectReason: "transport",
      },
    ]);
    expect(auth.requests).toEqual([resource]);
  }),
);

it.effect("sends replies ahead of stale frames and only the newest frame after an ack", () =>
  Effect.gen(function* () {
    const output = yield* Queue.make<ServerBrowser.ServerBrowserViewerOutput>();
    const released: number[] = [];
    const invalidated = yield* Deferred.make<void>();
    const frame = (id: number): ServerBrowser.ServerBrowserViewerOutput => ({
      _tag: "frame",
      data: new Uint8Array([id]),
      ack: Effect.sync(() => {
        released.push(id);
        onRelease();
      }),
    });
    // Chromium acks are forked, so they can land after the viewer has the next message.
    let onRelease = () => {};
    const releasedCount = (count: number) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            onRelease = () => {
              if (released.length >= count) resolve();
            };
            onRelease();
          }),
      );
    const browser = ServerBrowser.ServerBrowser.of({
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      mirrorResets: Stream.empty,
      mirrorCookies: () => Effect.void,
      openDownload: () => Effect.succeedNone,
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: () =>
        Effect.succeed({
          output,
          setPaused: () => Effect.void,
          setFrameCap: () => Effect.void,
          input: () => Effect.void,
          enqueueInput: () => Effect.void,
        }),
    });
    const services = yield* Layer.build(
      HttpRouter.serve(
        routeLayer.pipe(
          Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
          Layer.provide(platformLayer),
        ),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(
          makeAuth([AuthOrchestrationReadScope], undefined, () => Deferred.await(invalidated))
            .layer,
        ),
      ),
    );
    const server = Context.get(services, HttpServer.HttpServer);
    const origin = HttpServer.formatAddress(server.address).replace(/^http/, "ws");
    const received: Array<number | string> = [];
    let next = Promise.withResolvers<void>();
    const socket = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new WebSocket(
            `${origin}/api/preview-stream/ws?threadId=thread&tabId=tab&wsTicket=one-use-ticket`,
          ),
      ),
      (socket) => Effect.sync(() => socket.close()),
    );
    socket.binaryType = "arraybuffer";
    socket.addEventListener("message", (event) => {
      if (typeof event.data !== "string" && (event.data as ArrayBuffer).byteLength === 0) return;
      if (event.data === '{"type":"frameCapSupported"}') return;
      received.push(
        typeof event.data === "string"
          ? JSON.parse(event.data).type
          : new Uint8Array(event.data as ArrayBuffer)[0]!,
      );
      next.resolve();
    });

    yield* Queue.offer(output, frame(1));
    yield* Effect.promise(() => next.promise);
    next = Promise.withResolvers();
    yield* Queue.offerAll(output, [
      frame(2),
      frame(3),
      frame(4),
      { _tag: "probe", x: 0, y: 0, editable: false },
    ]);
    yield* Effect.promise(() => next.promise);
    expect(received).toEqual([1, "probe"]);
    yield* releasedCount(2);
    expect(released).toEqual([2, 3]);

    // The first ack answers the empty message sent ahead of frame 1 and gives the link's
    // latency; the second answers frame 1, and only then is Chromium released for it.
    const ackProbeAndFrame = () => {
      socket.send(JSON.stringify({ type: "ack" }));
      socket.send(JSON.stringify({ type: "ack" }));
    };
    next = Promise.withResolvers();
    ackProbeAndFrame();
    yield* Effect.promise(() => next.promise);
    expect(received).toEqual([1, "probe", 4]);
    yield* releasedCount(3);
    expect(released).toEqual([2, 3, 1]);

    // Two frames in a row came back as fast as the empty message ahead of them, so the
    // link takes up to six frames unacked and Chromium is released as each is sent. The
    // frame waiting behind them is replaced by a newer one, never sent after it.
    ackProbeAndFrame();
    yield* releasedCount(4);
    const receivedCount = (count: number) =>
      Effect.promise(async () => {
        while (received.length < count) {
          next = Promise.withResolvers();
          await next.promise;
        }
      });
    yield* Queue.offerAll(output, [
      ...[5, 6, 7, 8, 9, 10, 11, 12].map(frame),
      { _tag: "probe", x: 0, y: 0, editable: false },
    ]);
    yield* receivedCount(10);
    expect(received).toEqual([1, "probe", 4, 5, 6, 7, 8, 9, 10, "probe"]);
    yield* releasedCount(11);
    expect(released).toEqual([2, 3, 1, 4, 5, 6, 7, 8, 9, 10, 11]);
    ackProbeAndFrame();
    yield* receivedCount(11);
    expect(received).toEqual([1, "probe", 4, 5, 6, 7, 8, 9, 10, "probe", 12]);

    const closed = new Promise<void>((resolve) =>
      socket.addEventListener("close", () => resolve(), { once: true }),
    );
    yield* Deferred.succeed(invalidated, undefined);
    yield* Effect.promise(() => closed);
  }),
);

it.live.each([
  { scopes: [], error: undefined, status: 403 },
  { scopes: [], error: new EnvironmentAuth.ServerAuthMissingCredentialError({}), status: 401 },
])("rejects unauthorized stream connections before attaching a viewer (%s)", (testCase) =>
  Effect.gen(function* () {
    const auth = makeAuth(testCase.scopes, testCase.error);
    let attachments = 0;
    const browser = ServerBrowser.ServerBrowser.of({
      mirrorCookies: () => Effect.void,
      mirrorResets: Stream.empty,
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: () => Effect.succeedNone,
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: () => {
        attachments++;
        return Effect.die("unauthorized viewer must not attach");
      },
    });
    const handler = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          routeLayer.pipe(
            Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
            Layer.provide(platformLayer),
            Layer.provideMerge(auth.layer),
          ),
          { disableLogger: true },
        ),
      ),
      ({ dispose }) => Effect.promise(dispose),
    );
    const response = yield* Effect.promise(() =>
      handler.handler(
        new Request("http://t3.test/api/preview-stream/ws?threadId=thread&tabId=tab", {
          headers: { upgrade: "websocket" },
        }),
      ),
    );
    expect(response.status).toBe(testCase.status);
    expect(attachments).toBe(0);
  }),
);

it.live("serves a tab's download only to an authorized session", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = `${yield* fs.makeTempDirectoryScoped({ prefix: "t3-download-" })}/file`;
    yield* fs.writeFileString(path, "report contents");
    const requests: Array<unknown> = [];
    const browser = ServerBrowser.ServerBrowser.of({
      mirrorCookies: () => Effect.void,
      mirrorResets: Stream.empty,
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: (input) =>
        Effect.sync(() => {
          requests.push(input);
          return input.downloadId === "download-1"
            ? Option.some({ path, fileName: "Q3 report.csv" })
            : Option.none();
        }),
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: () => Effect.die("unused"),
    });
    const serve = (scopes: ReadonlyArray<AuthEnvironmentScope>, url: string, method = "GET") =>
      Effect.gen(function* () {
        const handler = yield* Effect.acquireRelease(
          Effect.sync(() =>
            HttpRouter.toWebHandler(
              routeLayer.pipe(
                Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
                Layer.provide(platformLayer),
                Layer.provideMerge(makeAuth(scopes, undefined).layer),
              ),
              { disableLogger: true },
            ),
          ),
          ({ dispose }) => Effect.promise(dispose),
        );
        return yield* Effect.promise(() => handler.handler(new Request(url, { method })));
      });
    const base = "http://t3.test/api/preview-stream/download?threadId=thread&tabId=tab";
    const denied = yield* serve([], `${base}&id=download-1`);
    expect(denied.status).toBe(403);
    expect(requests).toEqual([]);
    const response = yield* serve([AuthOrchestrationReadScope], `${base}&id=download-1`);
    expect(response.status).toBe(200);
    expect(response.headers.get("content-disposition")).toBe(
      'attachment; filename="Q3 report.csv"',
    );
    expect(yield* Effect.promise(() => response.text())).toBe("report contents");
    const head = yield* serve([AuthOrchestrationReadScope], `${base}&id=download-1`, "HEAD");
    expect(head.status).toBe(200);
    expect(head.headers.get("content-length")).toBe("15");
    expect(yield* Effect.promise(() => head.text())).toBe("");
    const deniedHead = yield* serve([], `${base}&id=download-1`, "HEAD");
    expect(deniedHead.status).toBe(403);
    const missing = yield* serve([AuthOrchestrationReadScope], `${base}&id=other`);
    expect(missing.status).toBe(404);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live("passes uploaded files to the page's open picker and needs operate scope", () =>
  Effect.gen(function* () {
    const answers: Array<{
      chooserId: string;
      files: Array<{ name: string; mimeType: string; text: string }>;
    }> = [];
    const browser = ServerBrowser.ServerBrowser.of({
      mirrorCookies: () => Effect.void,
      mirrorResets: Stream.empty,
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: () => Effect.succeedNone,
      answerFileChooser: (input) =>
        Effect.sync(() => {
          answers.push({
            chooserId: input.chooserId,
            files: input.files.map((file) => ({
              name: file.name,
              mimeType: file.mimeType,
              text: file.buffer.toString(),
            })),
          });
          return input.chooserId === "chooser-1";
        }),
      attachViewer: () => Effect.die("unused"),
    });
    const upload = (
      scopes: ReadonlyArray<AuthEnvironmentScope>,
      chooser: string,
      files: ReadonlyArray<File> = [new File(["hello"], "notes.txt", { type: "text/plain" })],
    ) =>
      Effect.gen(function* () {
        const handler = yield* Effect.acquireRelease(
          Effect.sync(() =>
            HttpRouter.toWebHandler(
              routeLayer.pipe(
                Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
                Layer.provide(platformLayer),
                Layer.provideMerge(makeAuth(scopes, undefined).layer),
              ),
              { disableLogger: true },
            ),
          ),
          ({ dispose }) => Effect.promise(dispose),
        );
        const body = new FormData();
        for (const file of files) body.append("file", file);
        return yield* Effect.promise(() =>
          handler.handler(
            new Request(
              `http://t3.test/api/preview-stream/upload?threadId=thread&tabId=tab&chooser=${chooser}`,
              { method: "POST", body },
            ),
          ),
        );
      });
    expect((yield* upload([AuthOrchestrationReadScope], "chooser-1")).status).toBe(403);
    expect(answers).toEqual([]);
    expect((yield* upload([AuthOrchestrationOperateScope], "chooser-1")).status).toBe(403);
    expect((yield* upload([AuthPreviewOperateScope], "chooser-1")).status).toBe(204);
    expect(
      (yield* upload([AuthPreviewOperateScope], "chooser-1", [
        new File(['{"ok":true}'], "config.json", { type: "application/json" }),
      ])).status,
    ).toBe(204);
    expect(answers).toEqual([
      {
        chooserId: "chooser-1",
        files: [{ name: "notes.txt", mimeType: "text/plain", text: "hello" }],
      },
      {
        chooserId: "chooser-1",
        files: [{ name: "config.json", mimeType: "application/json", text: '{"ok":true}' }],
      },
    ]);
    expect((yield* upload([AuthPreviewOperateScope], "stale")).status).toBe(409);
  }),
);

const decodeHostSetup = Schema.decodeUnknownEffect(Schema.fromJsonString(PreviewStreamHostSetup));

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

it.live.each([
  {
    error: new PreviewBrowserHost.PreviewBrowserSandboxError({
      setupCommand: "sudo t3 browser setup",
    }),
    need: "sandbox",
  },
  {
    error: new PreviewBrowserHost.PreviewBrowserLibrariesError({
      setupCommand: "sudo t3 browser setup",
      libraries: ["libnss3.so"],
    }),
    need: "libraries",
  },
  {
    error: new PreviewBrowserHost.PreviewBrowserLibrariesError({
      setupCommand:
        "sudo /home/a-long-username/.local/share/t3code/bin/t3 browser setup --base-dir /home/a-long-username/.t3",
      libraries: ["libnss3.so"],
    }),
    need: "libraries",
    command: "sudo npx t3 browser setup",
  },
])("tells viewers the command that sets up the host ($need)", ({ error, need, command }) =>
  Effect.gen(function* () {
    const browser = ServerBrowser.ServerBrowser.of({
      mirrorCookies: () => Effect.void,
      mirrorResets: Stream.empty,
      clearProfile: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: () => Effect.succeedNone,
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: () => Effect.fail(new ServerBrowser.ServerBrowserLaunchError({ cause: error })),
    });
    const services = yield* Layer.build(
      HttpRouter.serve(
        routeLayer.pipe(
          Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
          Layer.provide(platformLayer),
        ),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(makeAuth([AuthOrchestrationReadScope]).layer),
      ),
    );
    const server = Context.get(services, HttpServer.HttpServer);
    const origin = HttpServer.formatAddress(server.address).replace(/^http/, "ws");
    const closed = Promise.withResolvers<{ code: number; reason: string }>();
    const messages: string[] = [];
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        const socket = new WebSocket(
          `${origin}/api/preview-stream/ws?threadId=thread&tabId=tab&wsTicket=one-use-ticket`,
        );
        socket.addEventListener("message", (event) => messages.push(String(event.data)));
        socket.addEventListener("close", (event) =>
          closed.resolve({ code: event.code, reason: event.reason }),
        );
        return socket;
      }),
      (socket) => Effect.sync(() => socket.close()),
    );
    const { code, reason } = yield* Effect.promise(() => closed.promise);
    expect(code).toBe(PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE);
    expect(yield* decodeHostSetup(reason)).toEqual({
      need,
      command: command ?? "sudo t3 browser setup",
    });
    expect(messages.map((message) => JSON.parse(message))).toEqual([
      { type: "hostSetup", need, command: error.setupCommand },
    ]);
  }),
);

it.effect("pauses, resumes and resizes frame streaming over the wire for read-only viewers", () =>
  Effect.gen(function* () {
    const output = yield* Queue.make<ServerBrowser.ServerBrowserViewerOutput>();
    const attachments: Parameters<ServerBrowser.ServerBrowser["Service"]["attachViewer"]>[0][] = [];
    const pausedCalls: boolean[] = [];
    const pauseEvents = yield* Queue.unbounded<boolean>();
    const frameCaps = yield* Queue.unbounded<readonly [number, number]>();
    const ackedFrames = yield* Queue.unbounded<number>();
    const frame = (id: number): ServerBrowser.ServerBrowserViewerOutput => ({
      _tag: "frame",
      data: new Uint8Array([id]),
      ack: Queue.offer(ackedFrames, id).pipe(Effect.asVoid),
    });
    const browser = ServerBrowser.ServerBrowser.of({
      clearProfile: () => Effect.void,
      mirrorResets: Stream.empty,
      mirrorCookies: () => Effect.void,
      profileReporter: Effect.succeed(() => Effect.void),
      openDownload: () => Effect.succeedNone,
      answerFileChooser: () => Effect.succeed(false),
      attachViewer: (input) =>
        Effect.sync(() => {
          attachments.push(input);
          return {
            output,
            setPaused: (paused) =>
              Effect.sync(() => {
                pausedCalls.push(paused);
              }).pipe(Effect.andThen(Queue.offer(pauseEvents, paused)), Effect.asVoid),
            setFrameCap: (maxWidth, maxHeight) => Queue.offer(frameCaps, [maxWidth, maxHeight]),
            input: () => Effect.die("read-only viewer must not forward page input"),
            enqueueInput: () => Effect.die("read-only viewer must not forward page input"),
          };
        }),
    });
    const services = yield* Layer.build(
      HttpRouter.serve(
        routeLayer.pipe(
          Layer.provide(Layer.succeed(ServerBrowser.ServerBrowser, browser)),
          Layer.provide(platformLayer),
        ),
        { disableListenLog: true },
      ).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provide(makeAuth([AuthOrchestrationReadScope]).layer),
      ),
    );
    const server = Context.get(services, HttpServer.HttpServer);
    const origin = HttpServer.formatAddress(server.address).replace(/^http/, "ws");
    const receivedFrames: number[] = [];
    const receivedControl: string[] = [];
    let nextMessage = Promise.withResolvers<void>();
    const socket = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new WebSocket(
            `${origin}/api/preview-stream/ws?threadId=thread&tabId=tab&paused=true&wsTicket=one-use-ticket`,
          ),
      ),
      (socket) => Effect.sync(() => socket.close()),
    );
    socket.binaryType = "arraybuffer";
    const opened = Promise.withResolvers<void>();
    socket.addEventListener("open", () => opened.resolve(), { once: true });
    const frameCapSupported = Promise.withResolvers<void>();
    socket.addEventListener("message", (event) => {
      if (typeof event.data === "string") {
        const { type } = JSON.parse(event.data);
        if (type === "frameCapSupported") return frameCapSupported.resolve();
        receivedControl.push(type);
        nextMessage.resolve();
        return;
      }
      const data = new Uint8Array(event.data as ArrayBuffer);
      socket.send(JSON.stringify({ type: "ack" }));
      if (data.byteLength > 0) {
        receivedFrames.push(data[0]!);
        nextMessage.resolve();
      }
    });

    yield* Effect.promise(() => opened.promise);
    // Fork attachments also carry the session's recheck and viewer identity.
    expect(attachments).toEqual([
      expect.objectContaining({
        threadId: "thread",
        tabId: "tab",
        maxWidth: 1280,
        maxHeight: 800,
        quality: 70,
        canOperate: false,
        paused: true,
      }),
    ]);

    // Frames offered while paused are acked and never written to the WebSocket.
    yield* Queue.offerAll(output, [frame(1), { _tag: "probe", x: 1, y: 2, editable: false }]);
    yield* Effect.promise(() => nextMessage.promise);
    expect(yield* Queue.take(ackedFrames)).toBe(1);
    expect(receivedFrames).toEqual([]);
    expect(receivedControl).toEqual(["probe"]);

    // Resuming delivers frames again, even without operate scope.
    socket.send(JSON.stringify({ type: "resume" }));
    expect(yield* Queue.take(pauseEvents)).toBe(false);
    nextMessage = Promise.withResolvers();
    yield* Queue.offer(output, frame(2));
    yield* Effect.promise(() => nextMessage.promise);
    expect(yield* Queue.take(ackedFrames)).toBe(2);
    expect(receivedFrames).toEqual([2]);

    // Pausing again suppresses subsequent frames on the wire.
    socket.send(JSON.stringify({ type: "pause" }));
    expect(yield* Queue.take(pauseEvents)).toBe(true);
    nextMessage = Promise.withResolvers();
    yield* Queue.offerAll(output, [frame(3), { _tag: "probe", x: 3, y: 4, editable: true }]);
    yield* Effect.promise(() => nextMessage.promise);
    expect(yield* Queue.take(ackedFrames)).toBe(3);
    expect(receivedFrames).toEqual([2]);
    expect(pausedCalls).toEqual([false, true]);

    // The server says it changes the cap in place, then applies a new one, clamped,
    // to the attached viewer without attaching another.
    yield* Effect.promise(() => frameCapSupported.promise);
    socket.send(JSON.stringify({ type: "frameCap", maxWidth: 1600, maxHeight: 9000 }));
    expect(yield* Queue.take(frameCaps)).toEqual([1600, 4320]);
    expect(attachments).toHaveLength(1);
  }),
);
