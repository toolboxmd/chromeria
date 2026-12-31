import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeWS from "@effect/platform-node/NodeWS";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { AuthOrchestrationReadScope, AuthPreviewOperateScope } from "@t3tools/contracts/auth";
import { AuthSessionId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE,
  PREVIEW_STREAM_UNAVAILABLE_CLOSE_CODE,
  PreviewStreamHostSetup,
  PreviewViewerOpenInput,
  PreviewViewerUnavailableError,
  PreviewStreamInput,
  type PreviewViewerAccess,
} from "@t3tools/contracts/preview";
import { PreviewViewerClientRpcGroup, WS_METHODS } from "@t3tools/contracts/rpc";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Multipart from "effect/http/Multipart";
import * as Socket from "effect/socket/Socket";

import { authenticateMediaRequest } from "../auth/http.ts";
import { assetFileResponse, nativeDownloadResponse } from "../http.ts";
import { openMediaFile } from "../assets/MediaFile.ts";
import * as HttpBody from "effect/http/HttpBody";
import * as PreviewBrowser from "./PreviewBrowser.ts";
import * as PreviewBrowserHost from "./PreviewBrowserHost.ts";
import { makePreviewFrameWindow } from "./PreviewFrameWindow.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { requestUrl } from "../requestUrl.ts";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as AuthSessions from "../persistence/AuthSessions.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import { viewerAccess } from "../assets/LinkedResourceAccess.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import type * as Invocation from "../mcp/McpInvocationContext.ts";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import * as Digest from "effect/crypto/Digest";
import * as Scope from "effect/Scope";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Stream from "effect/Stream";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

const PREVIEW_STREAM_ROUTE_PREFIX = "/api/preview-stream";

type PreviewViewerBinding = {
  readonly input: PreviewViewerOpenInput;
  readonly generation: string;
} & (
  | {
      readonly type: "native";
      readonly authorize: Effect.Success<
        ReturnType<typeof EnvironmentAuth.nativeSessionAuthorization>
      >;
    }
  | { readonly type: "incoming"; readonly scope: Invocation.McpInvocationScope }
  | {
      readonly type: "outgoing";
      readonly origin: string;
      access: PreviewViewerAccess;
    }
);
const viewerRefused = (message: string) =>
  new OrchestratorMcpFailure({ code: "capability_denied", message });
const viewerUnsupported = () =>
  new OrchestratorMcpFailure({
    code: "invalid_request",
    message: "Authenticated resource-bound browser viewing is unsupported by this environment.",
  });
const decodeViewerInput = Schema.decodeUnknownEffect(PreviewViewerOpenInput);

export class PreviewViewers extends Context.Service<
  PreviewViewers,
  {
    readonly open: (
      session: EnvironmentAuth.AuthenticatedSession,
      input: PreviewViewerOpenInput,
    ) => Effect.Effect<PreviewViewerAccess, OrchestratorMcpFailure>;
    readonly accept: (
      scope: Invocation.McpInvocationScope,
      input: PreviewViewerOpenInput,
    ) => Effect.Effect<PreviewViewerAccess, OrchestratorMcpFailure>;
    readonly close: (sessionId: AuthSessionId, viewerId: string) => Effect.Effect<boolean>;
    readonly resolve: (
      viewerId: string,
      input: PreviewViewerOpenInput,
      generation: string,
    ) => Effect.Effect<
      | { readonly type: "local" }
      | { readonly type: "peer"; readonly origin: string; readonly ticket: string },
      OrchestratorMcpFailure
    >;
  }
>()("t3/preview/ServerBrowserStream/PreviewViewers") {}

export const clientHandlers = (
  session: EnvironmentAuth.AuthenticatedSession,
  viewers: PreviewViewers["Service"],
) =>
  PreviewViewerClientRpcGroup.of({
    [WS_METHODS.previewViewerOpen]: (input) =>
      viewers.open(session, input).pipe(
        Effect.mapError(
          (error) =>
            new PreviewViewerUnavailableError({
              reason:
                error.code === "invalid_request"
                  ? "unsupported"
                  : error.code === "capability_denied"
                    ? "denied"
                    : "unavailable",
            }),
        ),
      ),
    [WS_METHODS.previewViewerClose]: (input) => viewers.close(session.sessionId, input.viewerId),
  });

/** Source sessions own admissions. Destination credentials and routing stay server-private. */
export const layerViewers = Layer.effect(
  PreviewViewers,
  Effect.gen(function* () {
    const sessions = yield* SessionStore.SessionStore;
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const here = yield* environment.getEnvironmentId;
    const browser = yield* Effect.serviceOption(ServerBrowser.ServerBrowser);
    const access = yield* viewerAccess;
    const peers = yield* Effect.serviceOption(PeerMcpClient.PeerMcpClient);
    const links = yield* Effect.serviceOption(PeerLinks.PeerLinks);
    const nativeSessions = yield* AuthSessions.AuthSessionRepository;
    const lifetime = yield* Scope.Scope;
    const bindings = new Map<
      string,
      {
        readonly binding: PreviewViewerBinding;
        readonly sessionId: AuthSessionId;
        retiring: boolean;
        readonly retired: Deferred.Deferred<boolean>;
      }
    >();
    const closeRemote = (binding: PreviewViewerBinding) =>
      binding.type !== "outgoing"
        ? Effect.succeed(true)
        : Option.isSome(peers) && peers.value.closePreviewViewer !== undefined
          ? peers.value
              .closePreviewViewer({
                environmentId: binding.input.resource.environmentId,
                generation: binding.generation,
                viewerId: binding.access.viewerId,
              })
              .pipe(
                Effect.timeout("5 seconds"),
                Effect.orElseSucceed(() => false),
              )
          : Effect.succeed(false);
    const retire = (id: string): Effect.Effect<boolean> =>
      Effect.suspend(() => {
        const entry = bindings.get(id);
        if (entry === undefined) return Effect.succeed(true);
        if (entry.retiring) return Deferred.await(entry.retired);
        entry.retiring = true;
        return closeRemote(entry.binding).pipe(
          Effect.tap((closed) => Deferred.succeed(entry.retired, closed)),
          Effect.ensuring(Effect.sync(() => bindings.delete(id))),
        );
      });
    const resource = Effect.fn("ServerBrowserStream.resource")(function* (
      input: PreviewViewerOpenInput,
    ) {
      if (Option.isNone(browser) || browser.value.authorizeViewer === undefined)
        return yield* viewerUnsupported();
      // A missing tab is not a permission refusal: the tab closed or the server restarted.
      yield* browser.value.authorizeViewer(input.resource).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "session_unavailable",
              message: "This exact browser opening is no longer available.",
            }),
        ),
      );
    });
    const issue = Effect.fn("ServerBrowserStream.issue")(function* (
      sessionId: AuthSessionId,
      binding: PreviewViewerBinding,
    ) {
      const issued = yield* sessions
        .issueViewerToken({ sessionId, ...binding.input, generation: binding.generation })
        .pipe(
          Effect.mapError(() => viewerRefused("The source browser viewer could not be created.")),
        );
      bindings.set(issued.viewerId, {
        binding,
        sessionId,
        retiring: false,
        retired: yield* Deferred.make<boolean>(),
      });
      yield* Effect.forkIn(
        sessions
          .awaitViewerInvalidation(issued.viewerId)
          .pipe(Effect.ignore, Effect.andThen(retire(issued.viewerId))),
        lifetime,
      );
      const expiresAt =
        binding.type === "outgoing" &&
        binding.access.expiresAt < DateTime.formatIso(issued.expiresAt)
          ? binding.access.expiresAt
          : DateTime.formatIso(issued.expiresAt);
      return {
        viewerId: issued.viewerId,
        ticket: issued.token,
        expiresAt,
        streamBasePath: PREVIEW_STREAM_ROUTE_PREFIX,
      } satisfies PreviewViewerAccess;
    });
    const renew = Effect.fn("ServerBrowserStream.renew")(function* (
      sessionId: AuthSessionId,
      input: PreviewViewerOpenInput,
      scope?: Invocation.McpInvocationScope,
    ) {
      const entry = input.viewerId === undefined ? undefined : bindings.get(input.viewerId);
      const binding = entry?.binding;
      if (
        entry === undefined ||
        entry.retiring ||
        entry.sessionId !== sessionId ||
        binding === undefined ||
        binding.input.resource.environmentId !== input.resource.environmentId ||
        binding.input.resource.threadId !== input.resource.threadId ||
        binding.input.resource.tabId !== input.resource.tabId ||
        binding.input.resource.serverEpoch !== input.resource.serverEpoch ||
        binding.input.operation !== input.operation ||
        (scope !== undefined &&
          (binding.type !== "incoming" ||
            scope.peer?.generation !== binding.scope.peer?.generation ||
            scope.peer?.environmentId !== binding.scope.peer?.environmentId))
      )
        return yield* viewerRefused("The exact original browser viewer cannot be renewed.");
      const check = Effect.gen(function* () {
        if (bindings.get(input.viewerId!) !== entry || entry.retiring)
          return yield* viewerRefused("The browser viewer was retired.");
        if (binding.type === "native")
          yield* binding.authorize.pipe(
            Effect.mapError(() => viewerRefused("The original native client was retired.")),
          );
        else if (binding.type === "incoming") yield* access.incoming(binding.scope, binding.input);
        else yield* access.outgoing(binding.input, binding.generation);
        if (binding.type !== "outgoing") yield* resource(binding.input);
      });
      yield* check;
      if (binding.type === "outgoing") {
        if (Option.isNone(peers) || peers.value.openPreviewViewer === undefined)
          return yield* viewerUnsupported();
        const remote = yield* peers.value.openPreviewViewer({
          request: { ...binding.input, viewerId: binding.access.viewerId },
          generation: binding.generation,
        });
        yield* check;
        if (remote.access.viewerId !== binding.access.viewerId || remote.origin !== binding.origin)
          return yield* viewerRefused("The destination changed the original browser viewer.");
        binding.access = remote.access;
      }
      const issued = yield* sessions
        .issueViewerToken({
          sessionId,
          ...binding.input,
          viewerId: input.viewerId!,
          generation: binding.generation,
        })
        .pipe(
          Effect.mapError(() => viewerRefused("The active browser viewer could not be renewed.")),
        );
      yield* check;
      return {
        viewerId: issued.viewerId,
        ticket: issued.token,
        expiresAt:
          binding.type === "outgoing" &&
          binding.access.expiresAt < DateTime.formatIso(issued.expiresAt)
            ? binding.access.expiresAt
            : DateTime.formatIso(issued.expiresAt),
        streamBasePath: PREVIEW_STREAM_ROUTE_PREFIX,
      } satisfies PreviewViewerAccess;
    });
    return PreviewViewers.of({
      open: Effect.fn("ServerBrowserStream.open")(function* (session, untrusted) {
        const input = yield* decodeViewerInput(untrusted).pipe(
          Effect.mapError(() => viewerRefused("Invalid browser viewer resource.")),
        );
        if (input.viewerId !== undefined) return yield* renew(session.sessionId, input);
        const read = yield* EnvironmentAuth.nativeSessionAuthorization(
          session,
          AuthOrchestrationReadScope,
        ).pipe(Effect.provideService(AuthSessions.AuthSessionRepository, nativeSessions));
        const operate =
          input.operation === "control"
            ? yield* EnvironmentAuth.nativeSessionAuthorization(
                session,
                AuthPreviewOperateScope,
              ).pipe(Effect.provideService(AuthSessions.AuthSessionRepository, nativeSessions))
            : Effect.void;
        const authorize = read.pipe(Effect.andThen(operate));
        yield* authorize.pipe(
          Effect.mapError(() =>
            viewerRefused("The original native client no longer permits this browser operation."),
          ),
        );
        if (input.resource.environmentId === here) {
          yield* resource(input);
          return yield* issue(session.sessionId, {
            type: "native",
            input,
            generation: input.resource.serverEpoch,
            authorize,
          });
        }
        if (
          Option.isNone(peers) ||
          Option.isNone(links) ||
          peers.value.openPreviewViewer === undefined
        )
          return yield* viewerUnsupported();
        const link = yield* links.value
          .get(input.resource.environmentId)
          .pipe(Effect.mapError(() => viewerRefused("The browser environment is not linked.")));
        if (Option.isNone(link))
          return yield* viewerRefused("The browser environment is not linked.");
        const generation = link.value.launchIdentity;
        const remote = yield* peers.value.openPreviewViewer({
          request: input,
          generation,
        });
        const binding: PreviewViewerBinding = {
          type: "outgoing",
          input,
          generation,
          ...remote,
        };
        return yield* access.outgoing(input, generation).pipe(
          Effect.andThen(issue(session.sessionId, binding)),
          Effect.onError(() => closeRemote(binding).pipe(Effect.asVoid)),
        );
      }),
      accept: Effect.fn("ServerBrowserStream.accept")(function* (scope, input) {
        if (
          scope.client?.linked !== true ||
          scope.peer === undefined ||
          input.resource.environmentId !== here
        )
          return yield* viewerRefused("Browser viewing needs an authenticated peer link.");
        if (input.viewerId !== undefined)
          return yield* renew(AuthSessionId.make(scope.client.sessionId), input, scope);
        yield* access.incoming(scope, input);
        yield* resource(input);
        return yield* issue(AuthSessionId.make(scope.client.sessionId), {
          type: "incoming",
          input,
          generation: scope.peer.generation,
          scope,
        });
      }),
      close: Effect.fn("PreviewViewers.close")((sessionId, id) =>
        sessions
          .closeViewer(sessionId, id)
          .pipe(Effect.flatMap((closed) => (closed ? retire(id) : Effect.succeed(false)))),
      ),
      resolve: Effect.fn("ServerBrowserStream.resolve")(function* (id, input, generation) {
        const binding = bindings.get(id)?.binding;
        if (
          binding === undefined ||
          binding.generation !== generation ||
          binding.input.resource.environmentId !== input.resource.environmentId ||
          binding.input.resource.threadId !== input.resource.threadId ||
          binding.input.resource.tabId !== input.resource.tabId ||
          binding.input.resource.serverEpoch !== input.resource.serverEpoch ||
          binding.input.operation !== input.operation
        )
          return yield* viewerRefused("The exact browser viewer binding is unavailable.");
        if (binding.type === "native") {
          yield* binding.authorize.pipe(
            Effect.mapError(() =>
              viewerRefused("The original native client no longer permits this browser operation."),
            ),
          );
          yield* resource(input);
          return { type: "local" as const };
        }
        if (binding.type === "incoming") {
          yield* access.incoming(binding.scope, input);
          yield* resource(input);
          return { type: "local" as const };
        }
        yield* access.outgoing(binding.input, binding.generation);
        return { type: "peer" as const, origin: binding.origin, ticket: binding.access.ticket };
      }),
    });
  }),
);
/** Matches `PREVIEW_STREAM_TAB_GONE_CODE` in the client. */
const TAB_GONE_CODE = 4404;

const DEFAULT_QUALITY = 70;
const MAX_SOCKET_BUFFER_BYTES = 8 * 1024 * 1024;
const LATENCY_PROBE = new Uint8Array(0);
const textDecoder = new TextDecoder();
const decodeViewerMessage = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Union([
      PreviewStreamInput,
      Schema.StructWithRest(Schema.Struct({ type: Schema.Literal("ack") }), [
        Schema.Record(Schema.String, Schema.Unknown),
      ])
        .check(
          Schema.makeFilter(
            (input) => Object.keys(input).length === 1 || "Invalid frame acknowledgement.",
          ),
        )
        .pipe(Schema.decodeTo(Schema.Struct({ type: Schema.Literal("ack") }))),
      // Any viewer may pause or resume its own stream, or cap its frame size.
      Schema.Struct({ type: Schema.Literals(["pause", "resume"]) }),
      Schema.Struct({
        type: Schema.Literal("frameCap"),
        maxWidth: Schema.Number,
        maxHeight: Schema.Number,
      }),
    ]),
  ),
);

const validViewerMessage = (chunk: string | Uint8Array, canOperate: boolean) => {
  if (typeof chunk !== "string" || Buffer.byteLength(chunk) > 64 * 1024) return false;
  const decoded = decodeViewerMessage(chunk);
  return (
    Option.isSome(decoded) &&
    (decoded.value.type === "ack" ||
      decoded.value.type === "pause" ||
      decoded.value.type === "resume" ||
      decoded.value.type === "frameCap" ||
      canOperate)
  );
};

type NativeRecheck = Effect.Success<ReturnType<typeof EnvironmentAuth.nativeSessionAuthorization>>;
type PreviewRecheck = Effect.Effect<void, OrchestratorMcpFailure | Effect.Error<NativeRecheck>>;
type PreviewInvalidation = Effect.Effect<void, SessionStore.SessionCredentialVerificationError>;

const relaySocket = Effect.fn("ServerBrowserStream.relaySocket")(
  function* (
    request: HttpServerRequest.HttpServerRequest,
    endpoint: string,
    recheck: PreviewRecheck,
    invalidated: PreviewInvalidation,
    canOperate: boolean,
  ) {
    yield* recheck;
    const incoming = NodeHttpServerRequest.toIncomingMessage(request);
    delete incoming.headers["sec-websocket-extensions"];
    const client = yield* request.upgrade;
    const raw = yield* Effect.acquireRelease(
      Effect.sync(
        () =>
          new NodeWS.WebSocket(endpoint, {
            perMessageDeflate: false,
            maxPayload: MAX_SOCKET_BUFFER_BYTES,
          }),
      ),
      (socket) => Effect.sync(() => socket.close()),
    );
    const upstream = yield* Socket.fromWebSocket(Effect.succeed(raw), {
      openTimeout: "10 seconds",
      highWaterMark: MAX_SOCKET_BUFFER_BYTES,
    });
    const fromPeer = yield* upstream.reader;
    const fromClient = yield* client.reader;
    const toClient = yield* client.writer;
    const flush = Effect.callback<void, Socket.SocketError>((resume) => {
      incoming.socket.write(new Uint8Array(0), (cause) =>
        resume(
          cause
            ? Effect.fail(
                new Socket.SocketError({ reason: new Socket.SocketWriteError({ cause }) }),
              )
            : Effect.void,
        ),
      );
    });
    // A closing peer owns its close code even when a pending send fails first.
    const toPeer = (chunk: string | Uint8Array) =>
      Effect.callback<void, Socket.SocketError>((resume) => {
        raw.send(chunk, (cause) =>
          resume(
            cause
              ? raw.readyState === NodeWS.WebSocket.CLOSING ||
                raw.readyState === NodeWS.WebSocket.CLOSED
                ? Effect.never
                : Effect.fail(
                    new Socket.SocketError({ reason: new Socket.SocketWriteError({ cause }) }),
                  )
              : Effect.void,
          ),
        );
      });
    const pump = Effect.fn("ServerBrowserStream.pump")(function* (
      reader: Socket.Reader,
      write: (chunk: string | Uint8Array) => Effect.Effect<void, Socket.SocketError>,
      buffered: () => number,
      input: boolean,
    ) {
      while (true) {
        const chunks = yield* reader.pull;
        for (const chunk of chunks) {
          const bytes = typeof chunk === "string" ? Buffer.byteLength(chunk) : chunk.byteLength;
          if (
            buffered() + bytes + 14 > MAX_SOCKET_BUFFER_BYTES ||
            (input && !validViewerMessage(chunk, canOperate))
          )
            return yield* Effect.interrupt;
          yield* recheck;
          yield* write(chunk);
        }
      }
    });
    yield* Effect.raceFirst(
      invalidated,
      Effect.raceFirst(
        pump(
          fromPeer,
          (chunk) => toClient.write(chunk).pipe(Effect.andThen(flush)),
          () => incoming.socket.writableLength,
          false,
        ).pipe(
          Effect.catchTags({
            SocketError: (error) =>
              error.reason._tag === "SocketCloseError" && error.reason.code === 1013
                ? toClient
                    .write(new Socket.CloseEvent(1013, "browser input backlog"))
                    .pipe(Effect.andThen(flush), Effect.andThen(Effect.interrupt))
                : Effect.fail(error),
          }),
        ),
        pump(fromClient, toPeer, () => raw.bufferedAmount, true),
      ),
    );
    return HttpServerResponse.empty();
  },
  Effect.scoped,
  Effect.catchCause(() => Effect.succeed(HttpServerResponse.empty())),
);

const relayFile = Effect.fn("ServerBrowserStream.relayFile")(function* (
  request: HttpServerRequest.HttpServerRequest,
  endpoint: string,
  recheck: PreviewRecheck,
  invalidated: PreviewInvalidation,
) {
  yield* recheck;
  const clientOwner = yield* Effect.serviceOption(HttpClient.HttpClient);
  if (Option.isNone(clientOwner)) return yield* viewerUnsupported();
  const client = HttpClient.withScope(clientOwner.value);
  const headers: Record<string, string> = {};
  for (const key of ["range", "if-range", "content-type"])
    if (request.headers[key] !== undefined) headers[key] = request.headers[key];
  let bytes = 0;
  const body = request.stream.pipe(
    Stream.tap((chunk) => {
      bytes += chunk.byteLength;
      return bytes > UPLOAD_MAX_FILE_BYTES
        ? Effect.fail(viewerRefused("The browser upload exceeds its byte limit."))
        : recheck;
    }),
    Stream.interruptWhen(invalidated),
  );
  if (request.method !== "GET" && request.method !== "HEAD" && request.method !== "POST")
    return yield* viewerRefused("Unsupported browser file method.");
  const response = yield* client
    .execute(
      HttpClientRequest.make(request.method)(endpoint).pipe(
        HttpClientRequest.setHeaders(headers),
        request.method === "POST"
          ? HttpClientRequest.bodyStream(body, { contentType: request.headers["content-type"] })
          : (self) => self,
      ),
    )
    .pipe(Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }));
  if (response.status >= 300 && response.status < 400)
    return HttpServerResponse.text("Browser redirect refused", { status: 502 });
  const outgoing: Record<string, string> = { "cache-control": "no-store, no-transform" };
  for (const key of [
    "content-type",
    "etag",
    "content-length",
    "content-range",
    "accept-ranges",
    "content-disposition",
    "content-security-policy",
    "x-content-type-options",
  ])
    if (response.headers[key] !== undefined) outgoing[key] = response.headers[key];
  yield* recheck;
  return HttpServerResponse.stream(
    response.stream.pipe(
      Stream.tap(() => recheck),
      Stream.interruptWhen(invalidated),
    ),
    { status: response.status, headers: outgoing },
  );
});

const viewerRequest = Effect.fn("ServerBrowserStream.viewerRequest")(function* (url: URL) {
  const sessionOwner = yield* Effect.serviceOption(SessionStore.SessionStore);
  const viewerOwner = yield* Effect.serviceOption(PreviewViewers);
  if (Option.isNone(sessionOwner) || Option.isNone(viewerOwner)) return yield* viewerUnsupported();
  const sessions = sessionOwner.value;
  const viewers = viewerOwner.value;
  const ticket = url.searchParams.get("viewerTicket")!;
  const authenticate = sessions
    .admitViewerToken(ticket)
    .pipe(Effect.mapError(() => viewerRefused("The browser viewer expired or was retired.")));
  const viewer = yield* authenticate;
  if (
    viewer.resource.type !== "preview" ||
    url.searchParams.get("threadId") !== viewer.resource.threadId ||
    url.searchParams.get("tabId") !== viewer.resource.tabId
  )
    return yield* viewerRefused("The browser viewer names another resource.");
  const allowed = new Set(["viewerTicket", "threadId", "tabId"]);
  if (url.pathname.endsWith("/ws"))
    for (const key of ["maxWidth", "maxHeight", "quality", "interactive"]) allowed.add(key);
  if (url.pathname.endsWith("/download")) allowed.add("id");
  if (url.pathname.endsWith("/upload")) allowed.add("chooser");
  for (const key of url.searchParams.keys())
    if (!allowed.has(key) || url.searchParams.getAll(key).length !== 1)
      return yield* viewerRefused("Invalid browser resource selector.");
  if (url.pathname.endsWith("/upload") && viewer.operation !== "control")
    return yield* viewerRefused("This browser viewer is read-only.");
  const input = { resource: viewer.resource, operation: viewer.operation };
  const resolve = viewers.resolve(viewer.viewerId, input, viewer.generation);
  const resolved = yield* resolve;
  return {
    viewerId: viewer.viewerId,
    resolved,
    canOperate: viewer.operation === "control" && url.searchParams.get("interactive") !== "false",
    recheck: viewer.recheck.pipe(
      Effect.mapError(() => viewerRefused("The admitted browser viewer was retired.")),
      Effect.andThen(resolve),
      Effect.asVoid,
    ),
    invalidated: sessions.awaitViewerInvalidation(viewer.viewerId),
  };
});

const MAX_FRAME_WIDTH = 7680;
const MAX_FRAME_HEIGHT = 4320;
const FRAME_CAP_SUPPORTED = JSON.stringify({ type: "frameCapSupported" });

const intValue = (raw: unknown, fallback: number, max: number) => {
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? Math.min(Math.round(value), max) : fallback;
};

const intParam = (params: URLSearchParams, name: string, fallback: number, max: number) =>
  intValue(params.get(name), fallback, max);

type Frame = Extract<ServerBrowser.ServerBrowserViewerOutput, { readonly _tag: "frame" }>;

const isAck = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "ack";

const isPause = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "pause";

const isResume = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "resume";

const asFrameCap = (message: unknown) =>
  typeof message === "object" &&
  message !== null &&
  "type" in message &&
  message.type === "frameCap" &&
  "maxWidth" in message &&
  "maxHeight" in message
    ? {
        maxWidth: intValue(message.maxWidth, 0, MAX_FRAME_WIDTH),
        maxHeight: intValue(message.maxHeight, 0, MAX_FRAME_HEIGHT),
      }
    : null;

const parseMessage = (chunk: Uint8Array | string): unknown => {
  try {
    return JSON.parse(typeof chunk === "string" ? chunk : textDecoder.decode(chunk));
  } catch {
    return null;
  }
};

const makeHandler = Effect.fn("ServerBrowserStream.makeHandler")(
  function* (browser: ServerBrowser.ServerBrowser["Service"] | undefined) {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    if (Option.isNone(url)) return HttpServerResponse.text("Bad Request", { status: 400 });
    const kind =
      url.value.pathname === `${PREVIEW_STREAM_ROUTE_PREFIX}/ws`
        ? "ws"
        : url.value.pathname === `${PREVIEW_STREAM_ROUTE_PREFIX}/download`
          ? "download"
          : url.value.pathname === `${PREVIEW_STREAM_ROUTE_PREFIX}/upload`
            ? "upload"
            : undefined;
    if (kind === undefined) return HttpServerResponse.text("Not Found", { status: 404 });
    if (
      (kind === "ws" &&
        (request.method !== "GET" || request.headers.upgrade?.toLowerCase() !== "websocket")) ||
      (kind === "download" && request.method !== "GET" && request.method !== "HEAD") ||
      (kind === "upload" && request.method !== "POST")
    )
      return HttpServerResponse.text("Method Not Allowed", { status: 405 });
    const params = url.value.searchParams;
    const access = params.has("viewerTicket") ? yield* viewerRequest(url.value) : undefined;
    if (access?.resolved.type === "peer") {
      const upstream = new URLSearchParams(params);
      upstream.set("viewerTicket", access.resolved.ticket);
      const endpoint = `${access.resolved.origin}${PREVIEW_STREAM_ROUTE_PREFIX}/${kind}?${upstream}`;
      return kind === "ws"
        ? yield* relaySocket(
            request,
            endpoint.replace(/^http/, "ws"),
            access.recheck,
            access.invalidated,
            access.canOperate,
          )
        : yield* relayFile(request, endpoint, access.recheck, access.invalidated);
    }
    if (browser === undefined)
      return HttpServerResponse.text("The local browser service is unavailable", { status: 503 });
    if (kind === "download")
      return yield* serveDownload(browser, params, access?.recheck, access?.invalidated);
    if (kind === "upload")
      return yield* receiveUpload(browser, params, access?.recheck, access?.viewerId);
    const authenticateViewer = Effect.gen(function* () {
      const session = yield* authenticateMediaRequest(AuthOrchestrationReadScope);
      const canOperate =
        session.scopes.includes(AuthPreviewOperateScope) && params.get("interactive") !== "false";
      const read = yield* EnvironmentAuth.nativeSessionAuthorization(
        session,
        AuthOrchestrationReadScope,
      );
      const operate = canOperate
        ? yield* EnvironmentAuth.nativeSessionAuthorization(session, AuthPreviewOperateScope)
        : Effect.void;
      const sessionOwner = yield* Effect.serviceOption(SessionStore.SessionStore);
      return {
        viewerId: session.sessionId,
        canOperate,
        recheck: read.pipe(Effect.andThen(operate)),
        invalidated: Option.isSome(sessionOwner)
          ? sessionOwner.value.awaitInvalidation(session.sessionId)
          : Effect.never,
      };
    });
    const viewing = access ?? (yield* authenticateViewer);
    const { canOperate } = viewing;
    const recheck: PreviewRecheck = viewing.recheck;
    const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
    const invalidated: PreviewInvalidation = viewing.invalidated;
    yield* recheck;
    const paused = params.get("paused") === "true";
    const threadId = params.get("threadId") ?? "";
    const tabId = params.get("tabId") ?? "";
    if (threadId.length === 0 || tabId.length === 0) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const attached = yield* browser
          .attachViewer({
            threadId,
            tabId,
            canOperate,
            authorize: () => runPromise(recheck),
            resourceViewerId: viewing.viewerId,
            maxWidth: intParam(params, "maxWidth", 1280, MAX_FRAME_WIDTH),
            maxHeight: intParam(params, "maxHeight", 800, MAX_FRAME_HEIGHT),
            quality: intParam(params, "quality", DEFAULT_QUALITY, 100),
            ...(paused ? { paused: true } : {}),
          })
          .pipe(
            Effect.map((viewer) => ({ _tag: "attached" as const, viewer })),
            Effect.catchTags({
              ServerBrowserTabNotFoundError: () => Effect.succeed({ _tag: "gone" as const }),
              ServerBrowserLaunchError: (error) => {
                const setup = hostSetup(error.cause);
                if (setup !== undefined)
                  return Effect.succeed({ _tag: "hostSetup" as const, setup });
                return isBrowserUnavailable(error.cause)
                  ? Effect.succeed({ _tag: "unavailable" as const, message: error.cause.message })
                  : Effect.fail(error);
              },
            }),
          );
        const incoming = NodeHttpServerRequest.toIncomingMessage(request);
        // JPEGs are already compressed. Disabling deflate also keeps all
        // pending writes in the socket buffer we bound below, not a zlib queue.
        delete incoming.headers["sec-websocket-extensions"];
        const transport = incoming.socket;
        const socket = yield* request.upgrade;
        const reader = yield* socket.reader;
        const writer = yield* socket.writer;
        // A refused upgrade reads as an auth failure to ticket clients, so a
        // missing tab is a close code they stop on.
        const gone = writer.write(new Socket.CloseEvent(TAB_GONE_CODE, "tab closed"));
        if (attached._tag === "gone") {
          yield* gone;
          return HttpServerResponse.empty();
        }
        if (attached._tag === "hostSetup") {
          yield* writer.write(encodeJson({ type: "hostSetup", ...attached.setup }));
          yield* writer.write(
            new Socket.CloseEvent(
              PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE,
              closeReason(attached.setup),
            ),
          );
          return HttpServerResponse.empty();
        }
        if (attached._tag === "unavailable") {
          yield* writer.write(encodeJson({ type: "unavailable", message: attached.message }));
          yield* writer.write(
            new Socket.CloseEvent(
              PREVIEW_STREAM_UNAVAILABLE_CLOSE_CODE,
              Buffer.byteLength(attached.message) <= 123
                ? attached.message
                : "T3's headless browser is not available.",
            ),
          );
          return HttpServerResponse.empty();
        }
        const viewer = attached.viewer;
        // `write` returns once the frame is queued, so the viewer's `ack` messages say when
        // the link is done with it. One frame is on the wire and only the newest waits behind
        // it, so replies never queue behind stale images on a slow link. Only a link measured
        // as fast carries several unacked frames.
        const window = makePreviewFrameWindow({ maxBufferBytes: MAX_SOCKET_BUFFER_BYTES });
        let streamPaused = paused;
        let pending: Frame | null = null;
        // Each unacked frame, with Chromium's ack unless it has been released.
        const held: Array<{ readonly frame: Frame; readonly ack: Effect.Effect<void> | null }> = [];
        const disconnectSlowViewer = Effect.sync(() => transport.destroy()).pipe(
          Effect.andThen(Effect.interrupt),
        );
        const writeAll = (messages: Parameters<typeof writer.writeAll>[0]) =>
          Effect.suspend(() => {
            let bytes = 0;
            for (const data of messages) {
              bytes += (typeof data === "string" ? Buffer.byteLength(data) : data.byteLength) + 14;
            }
            if (transport.writableLength + bytes > MAX_SOCKET_BUFFER_BYTES) {
              return disconnectSlowViewer;
            }
            return recheck.pipe(Effect.andThen(writer.writeAll(messages)));
          });
        const write = (data: Uint8Array | string) => writeAll([data]);
        // Clients older servers never told this keep reconnecting to change the cap.
        yield* write(FRAME_CAP_SUPPORTED);
        const canSendFrame = (frame: Frame, now: number) =>
          window.canSend(
            now,
            transport.writableLength,
            frame.data.byteLength + 14,
            !viewer.isDownscaled?.(),
          );
        // Frames are frequent and share the session span.
        const sendFrame = Effect.fnUntraced(function* (frame: Frame, now: number) {
          // Viewers ack every binary message and cannot decode an empty one, so it paints
          // nothing and its ack times the link without an image on it.
          const probing = window.idle();
          if (probing) window.sent(now, true);
          window.sent(now, false, frame.data.byteLength);
          // On a fast link Chromium is released at once: waiting for the viewer would cap
          // capture at the frames Chromium leaves unacked per round trip.
          const release = window.fast();
          held.push({ frame, ack: release ? null : frame.ack });
          // One write, so no other frame can come between the empty message and its image.
          yield* writeAll(probing ? [LATENCY_PROBE, frame.data] : [frame.data]);
          if (release) yield* Effect.forkScoped(frame.ack);
        });
        const sendOutput = Effect.zip(Queue.take(viewer.output), Clock.currentTimeMillis).pipe(
          Effect.flatMap(([output, now]) => {
            switch (output._tag) {
              case "frame": {
                if (streamPaused) {
                  return Effect.forkScoped(output.ack).pipe(Effect.asVoid);
                }
                // A waiting frame is older, so a newer one replaces it and never follows it.
                const superseded = pending;
                const sending = canSendFrame(output, now);
                pending = sending ? null : output;
                // Never sent, but Chromium still waits for its ack.
                return Effect.andThen(
                  superseded ? Effect.forkScoped(superseded.ack) : Effect.void,
                  sending ? sendFrame(output, now) : Effect.void,
                );
              }
              case "viewport":
              case "control":
              case "controlFailed":
              case "clipboard":
              case "download":
              case "fileChooser":
              case "fileChooserClosed":
              case "selectMenu":
              case "selectMenuClosed":
              case "popup":
              case "pointer":
              case "probe": {
                const { _tag: type, ...data } = output;
                return write(JSON.stringify({ type, ...data }));
              }
              case "gone":
                return gone.pipe(Effect.andThen(Effect.interrupt));
              case "reconnect":
                return writer
                  .write(new Socket.CloseEvent(1012, "reconnect"))
                  .pipe(Effect.andThen(Effect.interrupt));
            }
          }),
        );
        const receive = Effect.fn("receive")(function* (chunk: Uint8Array | string) {
          if (access !== undefined && !validViewerMessage(chunk, canOperate))
            return yield* Effect.interrupt;
          const message = parseMessage(chunk);
          if (isPause(message) || isResume(message)) {
            const nextPaused = isPause(message);
            streamPaused = nextPaused;
            const dropped = nextPaused ? pending : null;
            if (nextPaused) pending = null;
            return yield* Effect.andThen(
              dropped ? Effect.forkScoped(dropped.ack) : Effect.void,
              viewer.setPaused(nextPaused).pipe(Effect.forkScoped, Effect.asVoid),
            );
          }
          const frameCap = asFrameCap(message);
          if (frameCap !== null) {
            if (frameCap.maxWidth === 0 || frameCap.maxHeight === 0) return;
            return yield* viewer
              .setFrameCap(frameCap.maxWidth, frameCap.maxHeight)
              .pipe(Effect.forkScoped, Effect.asVoid);
          }
          // Ownership serializes actions in the service. Keep reading so dialog
          // replies and takeover can unblock an action already waiting on the page.
          if (!isAck(message))
            return yield* recheck.pipe(
              Effect.andThen(canOperate ? viewer.enqueueInput(message) : Effect.void),
            );
          return yield* Effect.flatMap(Clock.currentTimeMillis, (now) => {
            const acked = window.acked(now);
            const received = acked?.kind === "frame" ? held.shift() : undefined;
            received?.frame.onReceived?.();
            if (acked?.kind === "frame") {
              viewer.reportDelivery?.(acked.delivery ?? null);
            }
            const next =
              !streamPaused && pending !== null && canSendFrame(pending, now) ? pending : null;
            if (next !== null) pending = null;
            // Forked: Chromium acks are paced and must not hold up input.
            return Effect.andThen(
              received?.ack ? Effect.forkScoped(received.ack) : Effect.void,
              next ? sendFrame(next, now) : Effect.void,
            );
          });
        });
        const receiveInput = reader.pull.pipe(
          Effect.flatMap((chunks) => Effect.forEach(chunks, receive, { discard: true })),
        );
        return yield* Effect.raceFirst(
          invalidated.pipe(Effect.andThen(Effect.interrupt)),
          Effect.raceFirst(Effect.forever(sendOutput), Effect.forever(receiveInput)),
        ).pipe(
          Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
          // Destroying the transport after queuing a close frame can reset the peer mid-write.
          Effect.catchTags({
            BrowserInputOverloaded: () =>
              writer
                .write(new Socket.CloseEvent(1013, "browser input backlog"))
                .pipe(Effect.as(HttpServerResponse.empty())),
          }),
        );
      }),
    ).pipe(
      Effect.catchTags({
        ServerBrowserLaunchError: (error) =>
          Effect.logWarning("server preview browser failed to start", { cause: error.cause }).pipe(
            Effect.as(HttpServerResponse.text("Service Unavailable", { status: 503 })),
          ),
      }),
      Effect.orElseSucceed(() => HttpServerResponse.empty()),
    );
  },
  Effect.catchTags({
    OrchestratorMcpFailure: () =>
      Effect.succeed(
        HttpServerResponse.text("Current browser viewer authority refused", { status: 403 }),
      ),
  }),
);

const hostSetup = (cause: unknown): PreviewStreamHostSetup | undefined =>
  isSandboxError(cause) && cause.setupCommand !== undefined
    ? { need: "sandbox", command: cause.setupCommand }
    : isLibrariesError(cause)
      ? { need: "libraries", command: cause.setupCommand }
      : undefined;
const isSandboxError = Schema.is(PreviewBrowserHost.PreviewBrowserSandboxError);
const isLibrariesError = Schema.is(PreviewBrowserHost.PreviewBrowserLibrariesError);
const isBrowserUnavailable = Schema.is(
  Schema.Union([
    PreviewBrowserHost.PreviewBrowserSandboxError,
    PreviewBrowserHost.PreviewBrowserRootError,
    PreviewBrowser.PreviewBrowserInstallError,
    PreviewBrowser.PreviewBrowserInstallingError,
    PreviewBrowser.PreviewBrowserUnsupportedError,
  ]),
);
const encodeHostSetup = Schema.encodeSync(Schema.fromJsonString(PreviewStreamHostSetup));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
// ws throws on a close reason over 123 bytes; the full command goes ahead as a message.
const closeReason = (setup: PreviewStreamHostSetup) => {
  const reason = encodeHostSetup(setup);
  return Buffer.byteLength(reason) <= 123
    ? reason
    : encodeHostSetup({ need: setup.need, command: "sudo npx t3 browser setup" });
};

/** `GET /api/preview-stream/download?threadId&tabId&id`: a file a server tab downloaded. */
const serveDownload = Effect.fn("ServerBrowserStream.serveDownload")(function* (
  browser: ServerBrowser.ServerBrowser["Service"],
  params: URLSearchParams,
  authorization?: PreviewRecheck,
  invalidated: PreviewInvalidation = Effect.never,
) {
  const recheck =
    authorization ??
    (yield* EnvironmentAuth.nativeSessionAuthorization(
      yield* authenticateMediaRequest(AuthOrchestrationReadScope),
      AuthOrchestrationReadScope,
    ));
  yield* recheck;
  const download = yield* browser.openDownload({
    threadId: params.get("threadId") ?? "",
    tabId: params.get("tabId") ?? "",
    downloadId: params.get("id") ?? "",
  });
  if (Option.isNone(download)) return HttpServerResponse.text("Not Found", { status: 404 });
  yield* recheck;
  if (download.value.resource !== undefined) {
    if (browser.inspectDownload === undefined || browser.readDownloadBlock === undefined)
      return yield* viewerUnsupported();
    const resource = download.value.resource;
    const current = recheck.pipe(
      Effect.mapError(() => viewerRefused("The native download reader was retired.")),
    );
    const authorize = browser.inspectDownload(resource, current);
    const read = browser.readDownloadBlock;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const response = yield* nativeDownloadResponse(
      resource,
      { authorize, readBlock: (offset) => read(resource, offset, current) },
      request.method,
      request.headers.range,
      request.headers["if-range"],
    );
    return response.body._tag === "Stream"
      ? HttpServerResponse.setBody(
          response,
          HttpBody.stream(
            response.body.stream.pipe(Stream.interruptWhen(invalidated)),
            response.body.contentType,
            response.body.contentLength,
          ),
        )
      : response;
  }
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Canonicalize parent aliases while retaining the final entry's no-follow check.
  const directory = yield* fs
    .realPath(path.dirname(download.value.path))
    .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(null)));
  if (directory === null) return HttpServerResponse.text("Not Found", { status: 404 });
  const filePath = path.join(directory, path.basename(download.value.path));
  yield* recheck;
  const file = yield* openMediaFile(filePath).pipe(
    Effect.catchIf(
      ({ cause }) => cause instanceof Error && "code" in cause && cause.code === "ENOENT",
      () => Effect.succeed(null),
    ),
  );
  if (file === null) return HttpServerResponse.text("Not Found", { status: 404 });
  const request = yield* HttpServerRequest.HttpServerRequest;
  const response = yield* assetFileResponse(
    { ...download.value, path: filePath, file, download: true },
    request.headers.range,
    request.headers["if-range"],
    request.method === "HEAD" ? "HEAD" : "GET",
  );
  yield* recheck;
  // A HEAD answer carries no body to recheck, and rewrapping it would drop its length.
  return response.body._tag === "Stream" && request.method !== "HEAD"
    ? HttpServerResponse.setBody(
        response,
        HttpBody.stream(
          response.body.stream.pipe(
            Stream.tap(() => recheck),
            Stream.interruptWhen(invalidated),
          ),
          response.body.contentType,
          response.body.contentLength,
        ),
      )
    : response;
});

const UPLOAD_MAX_FILE_BYTES = 100 * 1024 * 1024;
const UPLOAD_MAX_FILES = 20;

/**
 * `POST /api/preview-stream/upload?threadId&tabId&chooser` with multipart `file`
 * parts: answers the page's open file picker. No parts cancels it.
 */
const receiveUpload = Effect.fn("ServerBrowserStream.receiveUpload")(function* (
  browser: ServerBrowser.ServerBrowser["Service"],
  params: URLSearchParams,
  authorization?: PreviewRecheck,
  resourceViewerId?: string,
) {
  const recheck =
    authorization ??
    (yield* authenticateMediaRequest(AuthPreviewOperateScope).pipe(
      Effect.tap((session) =>
        Effect.sync(() => {
          resourceViewerId = session.sessionId;
        }),
      ),
      Effect.flatMap((session) =>
        EnvironmentAuth.nativeSessionAuthorization(session, AuthPreviewOperateScope),
      ),
    ));
  yield* recheck;
  const request = yield* HttpServerRequest.HttpServerRequest;
  const fs = yield* FileSystem.FileSystem;
  const parts = yield* request.multipart.pipe(
    Effect.provideContext(
      Multipart.limitsServices({
        maxParts: UPLOAD_MAX_FILES,
        maxFileSize: UPLOAD_MAX_FILE_BYTES,
        maxTotalSize: UPLOAD_MAX_FILE_BYTES,
        // By default a JSON part is read as a field, which would drop an uploaded `.json` file.
        fieldMimeTypes: [],
      }),
    ),
  );
  yield* recheck;
  const files = yield* Effect.forEach(
    Object.values(parts).flatMap((value) =>
      Array.isArray(value) ? value.filter(Multipart.isPersistedFile) : [],
    ),
    (file) =>
      fs.readFile(file.path).pipe(
        Effect.tap(() => recheck),
        Effect.map((bytes) => ({
          name: file.name,
          mimeType: file.contentType,
          buffer: Buffer.from(bytes),
        })),
      ),
  );
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
  const answered = yield* browser.answerFileChooser({
    threadId: params.get("threadId") ?? "",
    tabId: params.get("tabId") ?? "",
    chooserId: params.get("chooser") ?? "",
    files,
    authorize: () => runPromise(recheck),
    ...(resourceViewerId === undefined ? {} : { resourceViewerId }),
  });
  yield* recheck;
  return answered
    ? HttpServerResponse.empty({ status: 204 })
    : HttpServerResponse.text("The page's file picker is no longer open.", { status: 409 });
}, Effect.scoped);

export const routeLayer = HttpRouter.use(
  (router) =>
    Effect.gen(function* () {
      const browser = yield* Effect.serviceOption(ServerBrowser.ServerBrowser);
      const nativeSessions = yield* AuthSessions.AuthSessionRepository;
      const sessions = yield* Effect.serviceOption(SessionStore.SessionStore);
      const viewers = yield* Effect.serviceOption(PreviewViewers);
      const client = yield* Effect.serviceOption(HttpClient.HttpClient);
      const digest = yield* Digest.Digest;
      const platform = yield* Effect.context<
        HttpPlatform.HttpPlatform | FileSystem.FileSystem | Path.Path
      >();
      let handler = makeHandler(Option.getOrUndefined(browser)).pipe(
        Effect.provideContext(platform),
        Effect.provideService(AuthSessions.AuthSessionRepository, nativeSessions),
        Effect.provideService(Digest.Digest, digest),
      );
      if (Option.isSome(sessions))
        handler = handler.pipe(Effect.provideService(SessionStore.SessionStore, sessions.value));
      if (Option.isSome(viewers))
        handler = handler.pipe(Effect.provideService(PreviewViewers, viewers.value));
      if (Option.isSome(client))
        handler = handler.pipe(Effect.provideService(HttpClient.HttpClient, client.value));
      yield* router.add("GET", `${PREVIEW_STREAM_ROUTE_PREFIX}/*`, handler);
      yield* router.add("POST", `${PREVIEW_STREAM_ROUTE_PREFIX}/upload`, handler);
    }),
  // Downloads answer through the asset response, which hashes for its ETag.
).pipe(Layer.provide(NodeCrypto.layerDigest));
