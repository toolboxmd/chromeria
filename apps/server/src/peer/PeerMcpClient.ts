import * as Digest from "effect/crypto/Digest";
import { McpScheduledMutationReceipt } from "@t3tools/contracts/mcpRequest";
import type { RemoteSecretReceiptQuery } from "@t3tools/contracts/remoteSecret";
import * as RemoteSecretPersistence from "../secrets/remoteSecretPersistence.ts";
import * as SqlClient from "effect/sql/SqlClient";
import { RemoteSecretRetirementAck, RemoteSecretOrigin } from "@t3tools/contracts/remoteSecret";
import {
  RemoteSecretSupport,
  RemoteSecretResult,
  type RemoteSecretControl,
} from "@t3tools/contracts/remoteSecret";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import type {
  PeerAttachmentAssetResource,
  NativeBrowserDownloadAssetResource,
} from "@t3tools/contracts/assets";
import {
  DeviceViewerAccess,
  DeviceViewerProtocol,
  type DeviceViewerOpenInput,
} from "@t3tools/contracts/device";
import {
  PreviewViewerAccess,
  PreviewViewerProtocol,
  type PreviewViewerOpenInput,
} from "@t3tools/contracts/preview";
import * as AutomationAuthority from "../scheduledTasks/DestinationAutomationAuthority.ts";
import {
  PeerSavedPreviewAuthorizationRequest,
  PeerSavedPreviewAuthorizationResult,
  PeerSavedPreviewAuthorizationSupport,
} from "@t3tools/contracts/mcpRequest";
import {
  PeerSettledTasksResult,
  PeerTaskLifecycleRequest,
  PeerTaskLifecycleResult,
  PEER_TASK_LIFECYCLE_OUTCOMES_HEADER,
  type PeerSettledTasksRequest,
} from "@t3tools/contracts/peerTask";
import * as PeerLinkEvents from "./PeerLinkEvents.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Stream from "effect/Stream";
import { forkParked } from "../serverActivation.ts";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2LinkedSender } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PeerLinkError } from "@t3tools/contracts/peerLink";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Hex from "effect/encoding/Hex";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Queue from "effect/Queue";
import * as PubSub from "effect/PubSub";
import * as Scope from "effect/Scope";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as HttpBody from "effect/http/HttpBody";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerNoticeDelivery from "./PeerNoticeDelivery.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerAuthority from "./PeerAuthority.ts";
import { PeerAuthorityEnvelope } from "@t3tools/contracts/peerAuthority";
import { PeerRequestProtocol } from "@t3tools/contracts/peerAttachments";

/** The only MCP protocol version a T3 Code `/mcp` registers. */
const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeRequestProtocol = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PeerRequestProtocol),
);
const decodeSavedPreviewSupport = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PeerSavedPreviewAuthorizationSupport),
);
const decodeSavedPreviewResult = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PeerSavedPreviewAuthorizationResult),
);

/** Credential replies are small JSON, never an unbounded media/body transport. */
const deviceViewerReply = (response: HttpClientResponse.HttpClientResponse) =>
  response.stream.pipe(
    Stream.runFoldEffect(
      () => ({ size: 0, chunks: new Array<Uint8Array>() }),
      (state, chunk) => {
        if (state.size + chunk.byteLength > 16 * 1024)
          return Effect.fail(
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The device viewer credential reply exceeded its bound.",
            }),
          );
        return Effect.sync(() => {
          state.size += chunk.byteLength;
          state.chunks.push(chunk);
          return state;
        });
      },
    ),
    Effect.map((state) => {
      const bytes = new Uint8Array(state.size);
      let offset = 0;
      for (const chunk of state.chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      return new TextDecoder().decode(bytes);
    }),
  );
const decodeAutomationDisableAck = Schema.decodeUnknownEffect(
  Schema.fromJsonString(AutomationAuthority.AutomationDisableAck),
);
const decodeSecretDenial = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Struct({ message: Schema.String.check(Schema.isMaxLength(512)) })),
);
const secretRetirementFailure = () =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: "Secret retirement failed." });
const decodeSecretOrigin = Schema.decodeUnknownEffect(Schema.fromJsonString(RemoteSecretOrigin));
const decodeSecretRetirementAck = Schema.decodeUnknownEffect(
  Schema.fromJsonString(RemoteSecretRetirementAck),
);
const decodeSecretReceipt = Schema.decodeUnknownEffect(
  Schema.fromJsonString(McpScheduledMutationReceipt),
);
const decodeSecretSupport = Schema.decodeUnknownEffect(Schema.fromJsonString(RemoteSecretSupport));
const decodeSecretResult = Schema.decodeUnknownEffect(Schema.fromJsonString(RemoteSecretResult));
const PROTOCOL_VERSION = "2025-06-18";

/** A title can be any length; the header carrying it stays well under HTTP header limits. */
const SENDER_TITLE_MAX_LENGTH = 200;

/** The limits a call carries to the peer: the calling agent's modes here. */
export interface PeerCallLimits {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

/**
 * Calls a linked environment's T3 MCP tools as this environment's outside
 * agent. Each call carries the calling agent's limits in `T3-Mode-Limit`, so
 * the peer enforces the narrower of those and the link's own access.
 */
export type PeerDispatchStage = "sent" | "refused";

export class PeerMcpClient extends Context.Service<
  PeerMcpClient,
  {
    readonly remoteSecretReceipt?: (
      environmentId: EnvironmentId,
      generation: string,
      query: RemoteSecretReceiptQuery,
    ) => Effect.Effect<
      Option.Option<import("@t3tools/contracts/mcpRequest").McpScheduledMutationReceipt>,
      OrchestratorMcpFailure
    >;
    readonly remoteSecret?: (
      environmentId: EnvironmentId,
      generation: string,
      input?: {
        readonly authority?: PeerAuthorityEnvelope;
        readonly origin?: RemoteSecretOrigin;
        readonly body: RemoteSecretControl;
      },
    ) => Effect.Effect<RemoteSecretResult | undefined, OrchestratorMcpFailure>;
    /** Server-private access. The destination ticket never crosses the source client boundary. */
    readonly closeDeviceViewer?: (input: {
      readonly environmentId: EnvironmentId;
      readonly generation: string;
      readonly viewerId: string;
    }) => Effect.Effect<boolean, OrchestratorMcpFailure>;
    readonly openDeviceViewer?: (input: {
      request: DeviceViewerOpenInput;
      authority: PeerAuthorityEnvelope;
    }) => Effect.Effect<
      { readonly origin: string; readonly access: DeviceViewerAccess },
      OrchestratorMcpFailure
    >;
    readonly openPreviewViewer?: (input: {
      request: PreviewViewerOpenInput;
      authority: PeerAuthorityEnvelope;
    }) => Effect.Effect<
      { readonly origin: string; readonly access: PreviewViewerAccess },
      OrchestratorMcpFailure
    >;
    readonly closePreviewViewer?: (input: {
      readonly environmentId: EnvironmentId;
      readonly generation: string;
      readonly viewerId: string;
    }) => Effect.Effect<boolean, OrchestratorMcpFailure>;
    readonly readNativeBrowserDownload?: (input: {
      readonly resource: NativeBrowserDownloadAssetResource;
      readonly authority: PeerAuthorityEnvelope;
      readonly limits?: PeerCallLimits;
      readonly authorize: Effect.Effect<void, OrchestratorMcpFailure>;
    }) => Effect.Effect<
      {
        readonly authorize: Effect.Effect<void, OrchestratorMcpFailure>;
        readonly readBlock: (offset: number) => Effect.Effect<Uint8Array, OrchestratorMcpFailure>;
      },
      OrchestratorMcpFailure
    >;
    readonly readAttachment?: (input: {
      readonly resource: PeerAttachmentAssetResource;
      readonly authority: PeerAuthorityEnvelope;
      readonly limits?: PeerCallLimits;
      readonly authorize: Effect.Effect<void, OrchestratorMcpFailure>;
    }) => Effect.Effect<
      {
        readonly bytes: Uint8Array;
        readonly producer: "device" | "preview";
        readonly authorize: Effect.Effect<void, OrchestratorMcpFailure>;
      },
      OrchestratorMcpFailure
    >;
    readonly authorizeSavedPreview?: (input: {
      request: PeerSavedPreviewAuthorizationRequest;
      authority: PeerAuthorityEnvelope;
      limits: PeerCallLimits;
    }) => Effect.Effect<PeerSavedPreviewAuthorizationResult, OrchestratorMcpFailure>;
    readonly requireRequestProtocol?: (
      environmentId: EnvironmentId,
      generation?: string,
    ) => Effect.Effect<PeerRequestProtocol, OrchestratorMcpFailure>;
    readonly uploadAttachment: (input: {
      readonly environmentId: EnvironmentId;
      readonly generation: string;
      readonly relativeUrl: string;
      readonly bytes: Stream.Stream<Uint8Array, unknown>;
      readonly sizeBytes: number;
    }) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly start: Effect.Effect<void, never, Scope.Scope>;
    readonly drainSecretRetirements?: Effect.Effect<void, OrchestratorMcpFailure>;
    readonly drainAutomationDisables?: Effect.Effect<void, OrchestratorMcpFailure>;
    readonly requirePendingRequests?: (
      environmentId: EnvironmentId,
      generation?: string,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly requireTaskLifecycle?: (
      environmentId: EnvironmentId,
      generation?: string,
    ) => Effect.Effect<void, OrchestratorMcpFailure>;
    readonly taskLifecycle?: (
      environmentId: EnvironmentId,
      generation: string,
      input: Omit<PeerTaskLifecycleRequest, "environmentId" | "generation">,
    ) => Effect.Effect<PeerTaskLifecycleResult, OrchestratorMcpFailure>;
    /** One shared wait on a link for its quiet jobs; a destination without it answers `invalid_request`. */
    readonly settledTasks?: (
      environmentId: EnvironmentId,
      generation: string,
      tasks: PeerSettledTasksRequest["tasks"],
    ) => Effect.Effect<PeerSettledTasksResult, OrchestratorMcpFailure>;
    /** Calls `tool` on the peer and decodes its structured result with `success`. */
    readonly call: <S extends Schema.Decoder<unknown>>(input: {
      readonly environmentId: EnvironmentId;
      readonly tool: string;
      readonly arguments: Record<string, unknown>;
      readonly limits: PeerCallLimits;
      readonly questionCursor?: string | undefined;
      /** The thread here the call is made for, sent as `T3-Sender-Thread`. */
      readonly sender?: OrchestrationV2LinkedSender;
      readonly success: S;
      /** Refuse a launch replay through a replacement OAuth grant. */
      readonly expectedLinkIdentity?: string;
      /** The calling Promachos thread here, when it answers a request there. */
      readonly promachosThreadId?: ThreadId;
      readonly authority?: PeerAuthorityEnvelope;
      readonly sourceEnvironmentId?: EnvironmentId;
      readonly secretOrigin?: RemoteSecretOrigin | undefined;
      readonly requestOwner?: PeerAuthorityEnvelope["requestOwner"];
      readonly taskId?: import("@t3tools/contracts/baseSchemas").NodeId | undefined;
      /** Reports this tool's HTTP handoff and decoded final refusal, excluding negotiation. */
      readonly onDispatch?: (stage: PeerDispatchStage) => void;
    }) => Effect.Effect<S["Type"], OrchestratorMcpFailure>;
  }
>()("t3/peer/PeerMcpClient") {}

const ToolCallResponse = Schema.Struct({
  result: Schema.optional(
    Schema.Struct({
      content: Schema.Array(
        Schema.Struct({
          type: Schema.String,
          text: Schema.optional(Schema.String),
          data: Schema.optional(Schema.String),
          mimeType: Schema.optional(Schema.String),
        }),
      ),
      structuredContent: Schema.optional(Schema.Unknown),
      isError: Schema.optional(Schema.Boolean),
    }),
  ),
  error: Schema.optional(Schema.Struct({ code: Schema.Number, message: Schema.String })),
});
const decodeExchange = Schema.decodeUnknownEffect(
  Schema.fromJsonString(PeerAuthority.ExchangeResult),
);
const _decodeJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
const decodeToolCallResponse = Schema.decodeUnknownEffect(Schema.fromJsonString(ToolCallResponse));
const encodeRequestJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const PeerFailure = Schema.Struct({
  code: OrchestratorMcpFailure.fields.code,
  message: Schema.String,
  requestId: OrchestratorMcpFailure.fields.requestId,
  lastConfirmedStage: OrchestratorMcpFailure.fields.lastConfirmedStage,
});
const decodeFailure = Schema.decodeUnknownOption(Schema.fromJsonString(PeerFailure));
const decodeLaunchFailure = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      ...PeerFailure.fields,
      launchReceipt: OrchestratorMcpFailure.fields.launchReceipt,
    }),
  ),
);

const NOTHING_SENT =
  "The call did not run there. Retry once in a moment; if it fails again, tell the user instead of retrying.";
const OUTCOME_UNKNOWN =
  "The call may still have run there. Retry a read once. Do not repeat a send or launch unless reading there shows it did not arrive; if you cannot tell, tell the user the outcome is unknown.";

/**
 * A lost transport, as the agent that asked hears it: what kind of failure it
 * was, whether the call can have run there, and whether to retry. All stay
 * `orchestration_error`, which `RemoteDelegation` already follows again.
 */
export const transportFailure = {
  /** No address answered as this peer, so the token never left. */
  unreachable: (didNotAnswer: string) =>
    new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `${didNotAnswer} It may be offline or asleep, or its address may have changed, and the call did not run there. Retrying right away rarely helps: go on with other work and try again later, or tell the user it is unreachable.`,
    }),
  /** The peer answered the reachability check, then no session started. */
  sessionNotStarted: new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: `The linked environment answered a reachability check, then did not start a session. It may be waking up or restarting. ${NOTHING_SENT}`,
  }),
  /** The tool request left and no reply came back. */
  replyLost: new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: `The connection to the linked environment dropped before its reply arrived. ${OUTCOME_UNKNOWN}`,
  }),
  /** A 5xx is mostly a tunnel or proxy speaking for a peer behind it, such as Cloudflare's 524. */
  gateway: (status: number, toolRequestSent: boolean) =>
    new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: `The linked environment's address answered HTTP ${status} instead of T3 Code. That is usually a tunnel or proxy in front of it reporting that T3 Code there is down, restarting, or took too long. ${toolRequestSent ? OUTCOME_UNKNOWN : NOTHING_SENT}`,
    }),
};

/** The handshake's own transport failure, kept apart from one after the tool request left. */
class PeerSessionNotStarted extends Schema.TaggedError<PeerSessionNotStarted>()(
  "PeerSessionNotStarted",
  { cause: Schema.Defect() },
) {}

/** A 5xx from the peer's address, which says nothing lasting about the link. */
class PeerGatewayError extends Schema.TaggedError<PeerGatewayError>()("PeerGatewayError", {
  status: Schema.Number,
  toolRequestSent: Schema.Boolean,
}) {}

class PeerRpcFailure extends Schema.TaggedError<PeerRpcFailure>()("OrchestratorMcpFailure", {
  ...OrchestratorMcpFailure.fields,
  rpcCode: Schema.Number,
}) {}

/** A peer link problem, as the agent that asked hears it. */
const fromLinkError = (error: PeerLinkError) =>
  error.reason === "unreachable"
    ? transportFailure.unreachable(error.message)
    : new OrchestratorMcpFailure({
        code:
          error.reason === "unknown_link"
            ? "invalid_request"
            : error.reason === "expired" || error.reason === "incompatible"
              ? "capability_denied"
              : "orchestration_error",
        message: error.message,
      });

/** A peer whose links are off, by policy or an older one's Labs beta. Not final: a task there resumes once they are on. */
const linkedEnvironmentsOffThere = new OrchestratorMcpFailure({
  code: "orchestration_error",
  message:
    "The linked environment has linked environments turned off, by its organization's policy or, on an older version, in its Settings → Labs.",
});

/** The body of an MCP response: JSON, or a single server-sent event carrying JSON. */
const responseJson = (contentType: string | undefined, text: string) =>
  contentType?.includes("text/event-stream") === true
    ? text
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice("data:".length).trim())
        .join("")
    : text;

const make = Effect.gen(function* () {
  const runtimeThreads = yield* Effect.serviceOption(Threads.ThreadManagementService);
  const secretSql = yield* Effect.serviceOption(SqlClient.SqlClient);
  const links = yield* PeerLinks.PeerLinks;
  const httpClient = yield* HttpClient.HttpClient;
  const digester = yield* Digest.Digest;
  const authority = yield* Effect.serviceOption(PeerAuthority.PeerAuthority);
  const lifetime = yield* Scope.Scope;
  const delivery = yield* Effect.serviceOption(PeerNoticeDelivery.PeerNoticeDelivery);
  const channels = new Set<string>();
  const requestProtocolCache = new Map<string, PeerRequestProtocol>();
  const clearRequestProtocolCache = (environmentId: EnvironmentId) => {
    const prefix = `${environmentId}\0`;
    for (const key of requestProtocolCache.keys()) {
      if (key.startsWith(prefix)) requestProtocolCache.delete(key);
    }
  };
  const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const changes = yield* Effect.serviceOption(PeerLinkEvents.PeerLinkEvents);
  // One MCP session per peer and address, reused across calls. The peer keeps
  // sessions in memory, so a restart there answers 404 and we start a new one.
  const sessions = yield* Ref.make<ReadonlyMap<string, string>>(new Map());

  const post = Effect.fn("PeerMcpClient.post")(function* (
    url: string,
    token: string,
    body: unknown,
    headers: Record<string, string>,
    onDispatch?: () => void,
  ) {
    const encoded = yield* encodeRequestJson(body).pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "The peer request could not be encoded.",
          }),
      ),
    );
    const request = HttpClientRequest.post(`${url}/mcp`).pipe(
      HttpClientRequest.setHeaders({
        accept: "application/json, text/event-stream",
        authorization: `Bearer ${token}`,
        ...headers,
      }),
      HttpClientRequest.setBody(HttpBody.text(encoded, "application/json")),
    );
    const options = yield* Effect.serviceOption(FetchHttpClient.RequestInit);
    onDispatch?.();
    return yield* httpClient.execute(request).pipe(
      Effect.provideService(FetchHttpClient.RequestInit, {
        ...(Option.isSome(options) ? options.value : {}),
        redirect: "manual",
      }),
    );
  });

  // A peer that renews a used link says when it now ends; one that does not sends nothing.
  const recordLinkExpiry = (
    link: PeerLinks.ResolvedPeerLink["link"],
    headers: Readonly<Record<string, string>>,
  ) =>
    Option.match(
      Option.filter(
        Option.flatMap(
          Option.fromNullishOr(headers[McpInvocationContext.LINK_EXPIRES_AT_HEADER]),
          DateTime.make,
        ),
        (expiresAt) => !DateTime.Equivalence(expiresAt, link.expiresAt),
      ),
      {
        onNone: () => Effect.void,
        onSome: (expiresAt) => links.recordExpiry(link.environmentId, expiresAt),
      },
    );

  const openSession = Effect.fn("PeerMcpClient.openSession")(
    function* (
      { link, url, token }: PeerLinks.ResolvedPeerLink,
      limitHeader: Record<string, string>,
    ) {
      const initialized = yield* post(
        url,
        token,
        {
          jsonrpc: "2.0",
          id: 0,
          method: "initialize",
          params: {
            protocolVersion: PROTOCOL_VERSION,
            capabilities: {},
            clientInfo: { name: "t3code-peer", version: "1" },
          },
        },
        limitHeader,
      );
      const sessionId = initialized.headers["mcp-session-id"];
      if (initialized.status === 409 && limitHeader[PeerAuthority.LINK_HEADER] !== undefined)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The destination does not support peer authority v1.",
        });
      if (initialized.status !== 200 || sessionId === undefined) {
        const refusal = decodeFailure(yield* initialized.text);
        if (Option.isSome(refusal)) return yield* new OrchestratorMcpFailure(refusal.value);
        if (initialized.status === 403) return yield* linkedEnvironmentsOffThere;
        if (initialized.status >= 500) {
          return yield* new PeerGatewayError({
            status: initialized.status,
            toolRequestSent: false,
          });
        }
        return yield* new OrchestratorMcpFailure({
          code: initialized.status === 401 ? "capability_denied" : "orchestration_error",
          message:
            initialized.status === 401
              ? "The linked environment no longer accepts this link. It may have been revoked there; link it again."
              : `The linked environment refused to start an MCP session (HTTP ${initialized.status}).`,
        });
      }
      yield* recordLinkExpiry(link, initialized.headers);
      const notified = yield* post(
        url,
        token,
        { jsonrpc: "2.0", method: "notifications/initialized" },
        { ...limitHeader, "mcp-session-id": sessionId, "mcp-protocol-version": PROTOCOL_VERSION },
      );
      if (notified.status >= 500) {
        return yield* new PeerGatewayError({ status: notified.status, toolRequestSent: false });
      }
      return sessionId;
    },
    // Only the handshake is bounded: a forwarded tool call may wait for minutes.
    (effect, { url }) =>
      effect.pipe(
        Effect.timeout(PeerLinks.probeTimeout(url)),
        Effect.catchTags({
          HttpClientError: (cause) => Effect.fail(new PeerSessionNotStarted({ cause })),
          TimeoutError: (cause) => Effect.fail(new PeerSessionNotStarted({ cause })),
        }),
      ),
  );

  const ensureChannel = Effect.fn("PeerMcpClient.ensureChannel")(function* (
    resolved: PeerLinks.ResolvedPeerLink,
    self: EnvironmentId,
  ) {
    const key = `${resolved.link.environmentId}:${resolved.link.launchIdentity}`;
    if (Option.isNone(authority) || channels.has(key)) return;
    channels.add(key);
    const peerHeader = {
      environmentId: self,
      generation: resolved.link.launchIdentity,
      automationVersion: 1,
    };
    const handleFrame = Effect.fn("PeerMcpClient.handleFrame")(function* (
      current: PeerLinks.ResolvedPeerLink,
      frame: (typeof PeerAuthority.ExchangeResult.Type)["frames"][number],
    ) {
      const answer = yield* authority.value
        .process(current.link.environmentId, current.link.launchIdentity, frame)
        .pipe(
          Effect.provideService(
            PeerNoticeDelivery.PeerNoticeDelivery,
            Option.isSome(delivery) ? delivery.value : PeerNoticeDelivery.unavailable,
          ),
        );
      const acknowledged = yield* httpClient.execute(
        HttpClientRequest.post(`${current.url}/mcp/peer-control`).pipe(
          HttpClientRequest.setHeaders({
            authorization: `Bearer ${current.token}`,
            [PeerAuthority.LINK_HEADER]: json(peerHeader),
          }),
          HttpClientRequest.setBody(
            HttpBody.text(
              json({ ...peerHeader, answers: [answer], wait: false }),
              "application/json",
            ),
          ),
        ),
      );
      if (acknowledged.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code:
            acknowledged.status === 401 || acknowledged.status === 403
              ? "capability_denied"
              : "orchestration_error",
          message: "Peer control acknowledgement failed.",
        });
      yield* acknowledged.text;
    });
    // Intake keeps reading while earlier frames validate through another hop.
    // A batch boundary must never become the only reverse channel's lock.
    const polling = Effect.suspend(() => {
      let cursor = 0;
      return Stream.fromEffectRepeat(
        Effect.gen(function* () {
          const current = yield* links
            .resolve(resolved.link.environmentId)
            .pipe(Effect.mapError(fromLinkError));
          if (current.link.launchIdentity !== resolved.link.launchIdentity)
            return yield* new OrchestratorMcpFailure({
              code: "capability_denied",
              message: "The link control generation was replaced.",
            });
          const response = yield* httpClient.execute(
            HttpClientRequest.post(`${current.url}/mcp/peer-control`).pipe(
              HttpClientRequest.setHeaders({
                authorization: `Bearer ${current.token}`,
                [PeerAuthority.LINK_HEADER]: json(peerHeader),
              }),
              HttpClientRequest.setBody(
                HttpBody.text(
                  json({ ...peerHeader, answers: [], after: cursor }),
                  "application/json",
                ),
              ),
            ),
          );
          if (response.status !== 200)
            return yield* new OrchestratorMcpFailure({
              code:
                response.status === 401 || response.status === 403 || response.status === 409
                  ? "capability_denied"
                  : "orchestration_error",
              message: "The peer control channel is unavailable.",
            });
          const batch = yield* decodeExchange(yield* response.text);
          cursor = batch.cursor;
          return batch.frames.map((frame) => ({ current, frame }));
        }),
      ).pipe(
        Stream.flattenIterable,
        Stream.mapEffect(({ current, frame }) => handleFrame(current, frame), {
          concurrency: 8,
          unordered: true,
        }),
        Stream.runDrain,
      );
    });
    const streaming = Effect.gen(function* () {
      const current = yield* links
        .resolve(resolved.link.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (current.link.launchIdentity !== resolved.link.launchIdentity)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The link control generation was replaced.",
        });
      const response = yield* httpClient
        .execute(
          HttpClientRequest.get(`${current.url}/mcp/peer-control/stream`).pipe(
            HttpClientRequest.setHeaders({
              authorization: `Bearer ${current.token}`,
              [PeerAuthority.LINK_HEADER]: json(peerHeader),
              accept: "text/event-stream",
            }),
          ),
        )
        .pipe(Effect.timeout("5 seconds"));
      if (
        response.status !== 200 ||
        response.headers["content-type"]?.includes("text/event-stream") !== true
      )
        return yield* new OrchestratorMcpFailure({
          code:
            response.status === 401 || response.status === 403
              ? "capability_denied"
              : "orchestration_error",
          message: "Peer streaming is unavailable.",
        });
      yield* response.stream.pipe(
        Stream.timeout("30 seconds"),
        Stream.decodeText(),
        Stream.splitLines,
        Stream.filter((line) => line.startsWith("data: ")),
        Stream.mapEffect((line) => decodeExchange(line.slice(6))),
        Stream.flatMap((batch) => Stream.fromIterable(batch.frames)),
        Stream.mapEffect((frame) => handleFrame(current, frame), {
          concurrency: 8,
          unordered: true,
        }),
        Stream.runDrain,
      );
      return yield* new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: "Peer control stream closed.",
      });
    });
    yield* streaming.pipe(
      Effect.ensuring(Effect.sync(() => clearRequestProtocolCache(resolved.link.environmentId))),
      Effect.catchIf(
        (error) =>
          error._tag !== "SchemaError" &&
          !(error._tag === "OrchestratorMcpFailure" && error.code === "capability_denied"),
        () => polling,
      ),
      // oxlint-disable-next-line t3code/no-unbounded-retry -- background control channel: a peer that is down must reconnect when it returns; forked in the client lifetime, so its close or a non-transient failure ends it
      Effect.retry({
        schedule: Schedule.spaced("1 second"),
        while: (error) =>
          error._tag === "HttpClientError" ||
          (error._tag === "OrchestratorMcpFailure" && error.code === "orchestration_error"),
      }),
      Effect.ensuring(
        Effect.sync(() => {
          channels.delete(key);
          clearRequestProtocolCache(resolved.link.environmentId);
        }),
      ),
      Effect.ignoreCause({ log: true }),
      Effect.forkIn(lifetime),
    );
  });
  const deliverSecretRetirements = Effect.gen(function* () {
    if (Option.isNone(secretSql) || Option.isNone(environment)) return false;
    const sql = secretSql.value;
    const initialized = yield* sql<{
      name: string;
    }>`SELECT name FROM sqlite_master WHERE name='remote_secret_obligations'`;
    if (initialized.length === 0) return false;
    yield* RemoteSecretPersistence.reconcileObligations.pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    const pending = yield* sql<{
      request_id: string;
      environment_id: EnvironmentId;
      generation: string;
      origin_json: string;
    }>`SELECT request_id,environment_id,generation,origin_json FROM remote_secret_obligations WHERE pending=1 AND ack_json IS NULL`;
    for (const row of pending)
      yield* Effect.gen(function* () {
        if (links.resolveAutomationRecovery === undefined) return;
        const resolved = yield* links
          .resolveAutomationRecovery(row.environment_id, row.generation)
          .pipe(Effect.mapError(fromLinkError));
        const input = {
          version: 1 as const,
          environmentId: yield* environment.value.getEnvironmentId,
          generation: row.generation,
          requestId: row.request_id,
          origin: yield* decodeSecretOrigin(row.origin_json),
        };
        const response = yield* httpClient.execute(
          HttpClientRequest.post(`${resolved.url}/mcp/peer-control/secrets/retire`).pipe(
            HttpClientRequest.setHeaders({ authorization: `Bearer ${resolved.token}` }),
            HttpClientRequest.setBody(HttpBody.text(json(input), "application/json")),
          ),
        );
        if (response.status !== 200) return;
        const ack = yield* decodeSecretRetirementAck(yield* response.text);
        const { retired: _retired, ...identity } = ack;
        if (json(identity) !== json(input)) return;
        yield* sql`UPDATE remote_secret_obligations SET ack_json=${json(ack)} WHERE request_id=${row.request_id} AND generation=${row.generation} AND pending=1`;
      }).pipe(
        Effect.timeout("10 seconds"),
        Effect.catch(() => Effect.logWarning("Remote secret retirement remains unconfirmed.")),
      );
    return pending.length !== 0;
  });
  const deliverAutomationDisableBatch = Effect.gen(function* () {
    if (Option.isNone(authority)) return false;

    const batch = yield* authority.value.pendingAutomationDisables;
    yield* Effect.forEach(
      batch,
      (pending) =>
        Effect.gen(function* () {
          if (links.resolveAutomationRecovery === undefined)
            return yield* new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The original disable-only recovery resolver is unavailable.",
            });
          const resolved = yield* links
            .resolveAutomationRecovery(pending.environmentId, pending.generation)
            .pipe(Effect.mapError(fromLinkError));
          const response = yield* httpClient.execute(
            HttpClientRequest.post(`${resolved.url}/mcp/peer-control/automation-disable`).pipe(
              HttpClientRequest.setHeaders({ authorization: `Bearer ${resolved.token}` }),
              HttpClientRequest.setBody(
                HttpBody.text(
                  json({ version: 1, dependency: pending.dependency }),
                  "application/json",
                ),
              ),
            ),
          );
          if (response.status !== 200) return;
          const acknowledgement = yield* decodeAutomationDisableAck(yield* response.text);
          if (json(acknowledgement.dependency) !== json(pending.dependency))
            return yield* new OrchestratorMcpFailure({
              code: "capability_denied",
              message:
                "The automation acknowledgement does not match its exact original dependency.",
            });
          yield* authority.value.acknowledgeAutomationDisable(
            acknowledgement,
            pending.environmentId,
            pending.generation,
          );
        }).pipe(Effect.timeout("10 seconds"), Effect.ignoreCause({ log: true })),
      { concurrency: 4, discard: true },
    );
    return batch.length !== 0;
  });
  const drainAutomationDisables = deliverAutomationDisableBatch.pipe(Effect.asVoid);
  const disableWakeups = yield* Queue.sliding<void>(1);
  const recoverAutomationDisables = Queue.take(disableWakeups).pipe(
    Effect.andThen(
      Effect.forever(
        Effect.gen(function* () {
          const [secrets, disables] = yield* Effect.all(
            [
              deliverSecretRetirements.pipe(Effect.orElseSucceed(() => true)),
              deliverAutomationDisableBatch,
            ],
            { concurrency: 2 },
          );
          if (secrets || disables) {
            yield* Effect.sleep("2 seconds");
            return;
          }
          const deadline = Option.isSome(authority)
            ? yield* authority.value.nextAutomationDisableDeadline
            : null;
          if (deadline === null) yield* Queue.take(disableWakeups);
          else
            yield* Queue.take(disableWakeups).pipe(
              Effect.timeoutOrElse({
                duration: Math.max(0, deadline - (yield* Clock.currentTimeMillis)),
                orElse: () => Effect.void,
              }),
            );
        }).pipe(
          Effect.catch(() =>
            Effect.logWarning("Pending automation disable recovery is unavailable; retrying.").pipe(
              Effect.andThen(Effect.sleep("2 seconds")),
            ),
          ),
        ),
      ),
    ),
  );

  const reconnect = Effect.fn("PeerMcpClient.reconnect")(function* (id: EnvironmentId) {
    if (Option.isNone(environment) || Option.isNone(authority)) return;
    const resolved = yield* links.resolve(id).pipe(Effect.mapError(fromLinkError));
    if (resolved.capabilities.peerAuthority !== 1) return;
    const self = yield* environment.value.getEnvironmentId;
    const peerHeader = {
      environmentId: self,
      generation: resolved.link.launchIdentity,
      automationVersion: 1,
    };
    yield* openSession(resolved, {
      [PeerAuthority.LINK_HEADER]: json(peerHeader),
    });
    yield* ensureChannel(resolved, self);
  });
  const start = Option.isNone(authority)
    ? Effect.void
    : forkParked(
        Effect.gen(function* () {
          if (Option.isSome(changes)) {
            const automationChanges = yield* changes.value.subscribeAutomationChanges;
            yield* Effect.forever(
              PubSub.take(automationChanges).pipe(
                Effect.andThen(Queue.offer(disableWakeups, undefined)),
              ),
            ).pipe(Effect.forkIn(lifetime));
          }
          yield* Queue.offer(disableWakeups, undefined);
          yield* recoverAutomationDisables.pipe(Effect.forkIn(lifetime));
          const stored = yield* links.list;
          const updates = Option.isSome(changes) ? changes.value.changes : Stream.empty;
          yield* Stream.merge(
            Stream.fromIterable(stored.map((link) => link.environmentId)),
            updates,
          ).pipe(
            Stream.runForEach((id) =>
              Queue.offer(disableWakeups, undefined).pipe(
                Effect.andThen(reconnect(id)),
                // oxlint-disable-next-line t3code/no-unbounded-retry -- a stored link must reconnect once its peer is reachable; the while predicate or the client lifetime ends it
                Effect.retry({
                  schedule: Schedule.spaced("2 seconds"),
                  while: (error) =>
                    error._tag === "PeerSessionNotStarted" ||
                    error._tag === "PeerGatewayError" ||
                    (error._tag === "OrchestratorMcpFailure" &&
                      error.code === "orchestration_error"),
                }),
                Effect.ignoreCause({ log: true }),
                Effect.forkIn(lifetime),
              ),
            ),
          );
        }).pipe(Effect.ignoreCause({ log: true })),
      );

  const call: PeerMcpClient["Service"]["call"] = Effect.fn("PeerMcpClient.call")(
    function* (input) {
      let sends = 0;
      const resolved = yield* links.resolve(input.environmentId);
      if (
        input.expectedLinkIdentity !== undefined &&
        resolved.link.launchIdentity !== input.expectedLinkIdentity
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            "The destination was linked again. Its original launch identity cannot be replayed through the replacement link.",
        });
      }
      const peerHeader = {
        environmentId: input.authority?.environmentId ?? input.sourceEnvironmentId,
        generation: resolved.link.launchIdentity,
        automationVersion: 1,
      };
      const limitHeader: Record<string, string> = {
        [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
        ...(peerHeader.environmentId === undefined
          ? {}
          : {
              [PeerAuthority.LINK_HEADER]: json(peerHeader),
            }),
      };
      const senderHeader =
        input.sender === undefined
          ? {}
          : {
              [McpInvocationContext.SENDER_THREAD_HEADER]: [
                input.sender.environmentId,
                input.sender.threadId,
                // Whole code points, so a cut never leaves half an emoji for encodeURIComponent.
                Array.from(input.sender.title).slice(0, SENDER_TITLE_MAX_LENGTH).join(""),
              ]
                // encodeURIComponent throws on an unpaired surrogate, which a title can hold.
                .map((part) => encodeURIComponent(part.toWellFormed()))
                .join("/"),
            };
      // The peer keeps the name this environment paired with; this one follows a rename.
      const labelHeader = Option.isNone(environment)
        ? {}
        : {
            [McpInvocationContext.LINK_LABEL_HEADER]: encodeURIComponent(
              `${PeerLinks.LINK_CLIENT_NAME_PREFIX}${(yield* environment.value.getDescriptor).label}`.toWellFormed(),
            ),
          };
      const sessionKey = `${input.environmentId} ${resolved.url} ${resolved.link.launchIdentity} ${input.authority === undefined ? "legacy" : "authority-v1"}`;
      const callOnce = (sessionId: string) =>
        Effect.suspend(() => {
          return post(
            resolved.url,
            resolved.token,
            {
              jsonrpc: "2.0",
              id: 1,
              method: "tools/call",
              params: { name: input.tool, arguments: input.arguments },
            },
            {
              ...limitHeader,
              ...senderHeader,
              ...(input.secretOrigin === undefined
                ? {}
                : { [McpInvocationContext.SECRET_ORIGIN_HEADER]: json(input.secretOrigin) }),
              ...(input.requestOwner === undefined
                ? {}
                : { [McpInvocationContext.REQUEST_OWNER_HEADER]: json(input.requestOwner) }),
              ...(input.taskId === undefined
                ? {}
                : { [McpInvocationContext.TASK_ID_HEADER]: input.taskId }),
              ...(input.questionCursor === undefined
                ? {}
                : { [McpInvocationContext.QUESTION_CURSOR_HEADER]: input.questionCursor }),
              ...labelHeader,
              ...(input.promachosThreadId === undefined
                ? {}
                : { [McpInvocationContext.PROMACHOS_THREAD_HEADER]: input.promachosThreadId }),
              ...(input.authority === undefined
                ? {}
                : { [PeerAuthority.AUTHORITY_HEADER]: json(input.authority) }),
              "mcp-session-id": sessionId,
              "mcp-protocol-version": PROTOCOL_VERSION,
            },
            () => {
              sends++;
              input.onDispatch?.("sent");
            },
          );
        });
      const existing = (yield* Ref.get(sessions)).get(sessionKey);
      const sessionId = existing ?? (yield* openSession(resolved, limitHeader));
      // The initialized session outlives a tool request, including a long wait or cancellation.
      if (existing === undefined) {
        yield* Ref.update(sessions, (current) => new Map(current).set(sessionKey, sessionId));
      }
      if (input.authority !== undefined)
        yield* ensureChannel(resolved, input.authority.environmentId);

      let response = yield* callOnce(sessionId);
      if (response.status === 404) {
        const renewed = yield* openSession(resolved, limitHeader);
        yield* Ref.update(sessions, (current) => new Map(current).set(sessionKey, renewed));
        response = yield* callOnce(renewed);
      }
      if (response.status === 401) {
        return {
          result: Result.fail(
            new OrchestratorMcpFailure({
              code: "capability_denied",
              message:
                "The linked environment no longer accepts this link. It may have been revoked there; link it again.",
            }),
          ),
          sends,
          status: response.status,
        };
      }
      if (response.status !== 200) {
        const refusal = decodeFailure(yield* response.text);
        if (Option.isSome(refusal))
          return {
            result: Result.fail(new OrchestratorMcpFailure(refusal.value)),
            sends,
            status: response.status,
          };
        if (response.status === 403) return yield* linkedEnvironmentsOffThere;
        if (response.status >= 500) {
          return yield* new PeerGatewayError({ status: response.status, toolRequestSent: true });
        }
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: `The linked environment answered HTTP ${response.status}.`,
        });
      }
      yield* recordLinkExpiry(resolved.link, response.headers);
      const body = yield* decodeToolCallResponse(
        responseJson(response.headers["content-type"], yield* response.text),
      ).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the peer's malformed answer is not relayed to the agent
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The linked environment answered in an unexpected shape.",
            }),
        ),
      );
      if (body.error !== undefined) {
        return {
          result: Result.fail(
            new PeerRpcFailure({
              code: [-32700, -32600, -32601, -32602].includes(body.error.code)
                ? "invalid_request"
                : "orchestration_error",
              rpcCode: body.error.code,
              message: `JSON-RPC ${body.error.code}: ${body.error.message}`,
            }),
          ),
          sends,
          status: response.status,
        };
      }
      if (body.result === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The linked environment returned no result.",
        });
      }
      const text = body.result.content.map((part) => part.text ?? "").join("");
      if (body.result.isError === true) {
        // A refusal keeps the peer's own code, so the agent sees why it was refused.
        const refused =
          input.tool === "t3_thread_launch" ? decodeLaunchFailure(text) : decodeFailure(text);
        return {
          result: Result.fail(
            refused._tag === "Some"
              ? new OrchestratorMcpFailure(refused.value)
              : new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: text || "The linked environment refused the call.",
                }),
          ),
          sends,
          status: response.status,
        };
      }
      const success = Schema.fromJsonString(input.success);
      const decoded = yield* Schema.decodeEffect(success)(
        body.result.structuredContent === undefined ? text : json(body.result.structuredContent),
      ).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the peer's malformed answer is not relayed to the agent
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message:
                "The linked environment's answer did not match this version. Update both environments.",
            }),
        ),
      );
      return {
        result:
          input.tool === "t3_attachment_prepare_upload" &&
          typeof decoded === "object" &&
          decoded !== null
            ? Result.succeed({ ...decoded, uploadOrigin: new URL(resolved.url).origin })
            : Result.succeed(decoded),
        sends,
        status: response.status,
      };
    },
    (effect, input) =>
      effect.pipe(
        Effect.tapError((error) =>
          // Listing checks again whether the peer answers, so a stored
          // "did not answer" would only outlast the peer waking up.
          error._tag === "HttpClientError" ||
          error._tag === "PeerSessionNotStarted" ||
          error._tag === "PeerGatewayError" ||
          (error._tag === "PeerLinkError" && error.reason === "unreachable")
            ? Effect.void
            : links.recordOutcome(input.environmentId, { error: error.message }),
        ),
        // HTTP failures retain their link error on the normalized refusal path.
        Effect.tap(({ result, status }) =>
          links.recordOutcome(input.environmentId, {
            error: status !== 200 && Result.isFailure(result) ? result.failure.message : null,
          }),
        ),
        // The agent hears a lost transport plainly.
        Effect.catchTags({
          PeerLinkError: (error) => Effect.fail(fromLinkError(error)),
          PeerSessionNotStarted: () => Effect.fail(transportFailure.sessionNotStarted),
          PeerGatewayError: (error) =>
            Effect.fail(transportFailure.gateway(error.status, error.toolRequestSent)),
          // Past the handshake, so the tool request left before the transport dropped.
          HttpClientError: () => Effect.fail(transportFailure.replyLost),
        }),
        Effect.flatMap(({ result, sends }) => {
          // A renewed refusal cannot disprove acceptance of an earlier send.
          if (
            sends === 1 &&
            Result.isFailure(result) &&
            result.failure.code !== "orchestration_error" &&
            result.failure.code !== "outcome_unknown"
          )
            input.onDispatch?.("refused");
          return Effect.fromResult(result);
        }),
      ),
  );

  // Link generations whose destination answers lifecycle requests with typed outcomes.
  const typedOutcomes = new Map<string, boolean>();
  const outcomesKey = (environmentId: EnvironmentId, generation: string) =>
    `${environmentId}\n${generation}`;
  const lifecycleRequest = Effect.fn("PeerMcpClient.lifecycleRequest")(
    function* (
      environmentId: EnvironmentId,
      generation?: string,
      input?:
        | Omit<PeerTaskLifecycleRequest, "environmentId" | "generation">
        | Pick<PeerSettledTasksRequest, "tasks">,
      pendingRequests = false,
    ) {
      const resolved = yield* links.resolve(environmentId).pipe(Effect.mapError(fromLinkError));
      if (generation !== undefined && generation !== resolved.link.launchIdentity)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The delegated task belongs to another link generation.",
        });
      if (Option.isNone(environment))
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The local environment identity is unavailable.",
        });
      const self = yield* environment.value.getEnvironmentId;
      const peer = { environmentId: self, generation: resolved.link.launchIdentity };
      let modeLimit: string | undefined;
      if (input !== undefined && "operation" in input && input.operation.type === "stop") {
        const threads = Option.orElse(
          yield* Effect.serviceOption(Threads.ThreadManagementService),
          () => runtimeThreads,
        );
        if (Option.isNone(threads))
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The parent task is unavailable.",
          });
        const { pair, operation } = input;
        const parent = yield* threads.value.getThreadRecords(pair.parentThreadId, ["subagents"], {
          subagentIds: [pair.taskId],
        });
        const remote = parent.subagents.find(
          (t) => t.id === pair.taskId && t.origin === "app_owned",
        )?.remoteChild;
        if (
          remote?.threadId !== pair.childThreadId ||
          remote.environmentId !== environmentId ||
          remote.launch?.linkIdentity !== generation ||
          remote.stop?.requestId !== operation.requestId ||
          remote.stop.reason !== operation.reason
        )
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The parent has no matching Stop.",
          });
        modeLimit = `${parent.thread.runtimeMode}/${parent.thread.interactionMode}`;
        if (resolved.capabilities.peerAuthority === 1) yield* ensureChannel(resolved, self);
      }
      const request =
        input === undefined
          ? HttpClientRequest.get(
              `${resolved.url}/mcp/peer-control/${pendingRequests ? "pending-requests" : "tasks"}`,
            )
          : HttpClientRequest.post(
              `${resolved.url}/mcp/peer-control/${"tasks" in input ? "tasks/settled" : "tasks"}`,
            ).pipe(
              HttpClientRequest.setBody(
                HttpBody.text(json({ ...peer, ...input }), "application/json"),
              ),
            );
      const response = yield* httpClient.execute(
        request.pipe(
          HttpClientRequest.setHeaders({
            authorization: `Bearer ${resolved.token}`,
            ...(modeLimit === undefined
              ? {}
              : { [McpInvocationContext.MODE_LIMIT_HEADER]: modeLimit }),
            ...(input !== undefined &&
            "operation" in input &&
            typedOutcomes.get(outcomesKey(environmentId, resolved.link.launchIdentity)) === true
              ? { [PEER_TASK_LIFECYCLE_OUTCOMES_HEADER]: "1" }
              : {}),
          }),
        ),
      );
      if (response.status === 404 || response.status === 409)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: pendingRequests
            ? "The destination does not support verified pending request actions. Update both environments; no request action was accepted."
            : "The destination does not support delegated lifecycle v1. Update both environments; no lifecycle operation was accepted.",
        });
      if (response.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code:
            response.status === 401 || response.status === 403
              ? "capability_denied"
              : "orchestration_error",
          message: "The delegated lifecycle operation could not be confirmed.",
        });
      const text = yield* response.text;
      const current = yield* links.get(environmentId).pipe(Effect.mapError(fromLinkError));
      if (Option.isNone(current) || current.value.launchIdentity !== resolved.link.launchIdentity)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            "The delegated lifecycle reply belongs to a link generation that is no longer current.",
        });
      return text;
    },
    Effect.timeout("30 seconds"),
    Effect.catchTags({
      TimeoutError: () =>
        Effect.fail(
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The delegated lifecycle operation timed out without confirmation.",
          }),
        ),
      HttpClientError: () =>
        Effect.fail(
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The delegated execution environment is unreachable.",
          }),
        ),
    }),
  );
  const decodeLifecycleVersion = Schema.decodeUnknownEffect(
    Schema.fromJsonString(
      Schema.Struct({
        version: Schema.Literal(1),
        lifecycleOutcomes: Schema.optional(Schema.Literal(1)),
      }),
    ),
  );
  const requireTaskLifecycle: NonNullable<PeerMcpClient["Service"]["requireTaskLifecycle"]> = (
    environmentId,
    generation,
  ) =>
    lifecycleRequest(environmentId, generation).pipe(
      Effect.flatMap(decodeLifecycleVersion),
      Effect.flatMap((support) =>
        generation === undefined
          ? Effect.void
          : Effect.sync(() => {
              typedOutcomes.set(
                outcomesKey(environmentId, generation),
                support.lifecycleOutcomes === 1,
              );
            }),
      ),
      Effect.mapError((error) =>
        error._tag === "OrchestratorMcpFailure"
          ? error
          : new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "The destination does not support delegated lifecycle v1; no delegated work was created.",
            }),
      ),
    );
  const stripInboundSnapshotFirstObservedAt = (snapshot: unknown): unknown => {
    if (typeof snapshot !== "object" || snapshot === null || !("requests" in snapshot)) {
      return snapshot;
    }
    const requests = (snapshot as { readonly requests?: unknown }).requests;
    if (!Array.isArray(requests)) return snapshot;
    return {
      ...snapshot,
      requests: requests.map((request) => {
        if (typeof request !== "object" || request === null || !("firstObservedAt" in request)) {
          return request;
        }
        const { firstObservedAt: _ignored, ...rest } = request as Record<string, unknown>;
        return rest;
      }),
    };
  };
  const stripInboundLifecycleFirstObservedAt = (raw: unknown): unknown => {
    if (typeof raw !== "object" || raw === null) return raw;
    const record = raw as Record<string, unknown>;
    if (record.type === "snapshot" && "snapshot" in record) {
      return { ...record, snapshot: stripInboundSnapshotFirstObservedAt(record.snapshot) };
    }
    if (
      record.type === "observation" &&
      typeof record.observation === "object" &&
      record.observation !== null &&
      "snapshot" in record.observation
    ) {
      return {
        ...record,
        observation: {
          ...record.observation,
          snapshot: stripInboundSnapshotFirstObservedAt(
            (record.observation as { readonly snapshot?: unknown }).snapshot,
          ),
        },
      };
    }
    if (
      record.type === "view" &&
      typeof record.view === "object" &&
      record.view !== null &&
      "snapshot" in record.view
    ) {
      return {
        ...record,
        view: {
          ...record.view,
          snapshot: stripInboundSnapshotFirstObservedAt(
            (record.view as { readonly snapshot?: unknown }).snapshot,
          ),
        },
      };
    }
    return raw;
  };
  const decodeLifecycleJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
  const decodeLifecycleResult = Schema.decodeUnknownEffect(PeerTaskLifecycleResult);
  const decodeLifecycle = (raw: string) =>
    decodeLifecycleJson(raw).pipe(
      Effect.map(stripInboundLifecycleFirstObservedAt),
      Effect.flatMap(decodeLifecycleResult),
    );
  const taskLifecycle: NonNullable<PeerMcpClient["Service"]["taskLifecycle"]> = (
    environmentId,
    generation,
    input,
  ) =>
    (typedOutcomes.has(outcomesKey(environmentId, generation))
      ? Effect.void
      : requireTaskLifecycle(environmentId, generation).pipe(Effect.ignore)
    ).pipe(
      Effect.andThen(lifecycleRequest(environmentId, generation, input)),
      Effect.flatMap(decodeLifecycle),
      Effect.mapError((error) =>
        error._tag === "OrchestratorMcpFailure"
          ? error
          : new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The destination lifecycle response is incompatible.",
            }),
      ),
    );
  const decodeSettled = Schema.decodeUnknownEffect(Schema.fromJsonString(PeerSettledTasksResult));
  const settledTasks: NonNullable<PeerMcpClient["Service"]["settledTasks"]> = (
    environmentId,
    generation,
    tasks,
  ) =>
    lifecycleRequest(environmentId, generation, { tasks }).pipe(
      Effect.flatMap(decodeSettled),
      Effect.mapError((error) =>
        error._tag === "OrchestratorMcpFailure"
          ? error
          : new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The destination settled-job response is incompatible.",
            }),
      ),
    );
  const uploadAttachment: PeerMcpClient["Service"]["uploadAttachment"] = Effect.fn(
    "PeerMcpClient.uploadAttachment",
  )(function* (input) {
    const resolved = yield* links.resolve(input.environmentId).pipe(Effect.mapError(fromLinkError));
    if (
      resolved.link.launchIdentity !== input.generation ||
      !/^\/api\/attachments\/upload\/[A-Za-z0-9_.-]+$/.test(input.relativeUrl)
    )
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "The attachment transfer does not match its destination grant or upload route.",
      });
    const response = yield* httpClient
      .execute(
        HttpClientRequest.post(`${resolved.url}${input.relativeUrl}`).pipe(
          HttpClientRequest.setBody(
            HttpBody.stream(input.bytes, "application/octet-stream", input.sizeBytes),
          ),
        ),
      )
      .pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The attachment transfer response was lost; retry the original request key.",
            }),
        ),
      );
    if (response.status !== 204)
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "The destination did not accept the attachment bytes.",
      });
  });
  const requireRequestProtocol: NonNullable<PeerMcpClient["Service"]["requireRequestProtocol"]> =
    Effect.fn("PeerMcpClient.requireRequestProtocol")(function* (environmentId, generation) {
      const linkOption = yield* links.get(environmentId).pipe(Effect.mapError(fromLinkError));
      if (Option.isSome(linkOption)) {
        const link = linkOption.value;
        const now = yield* DateTime.now;
        if (
          DateTime.isGreaterThan(link.expiresAt, now) &&
          (generation === undefined || link.launchIdentity === generation) &&
          channels.has(`${environmentId}:${link.launchIdentity}`)
        ) {
          const cacheKey = `${environmentId}\0${link.launchIdentity}\0${link.urls.join("\0")}`;
          const cached = requestProtocolCache.get(cacheKey);
          if (cached !== undefined) return cached;
        }
      }
      const resolved = yield* links.resolve(environmentId).pipe(Effect.mapError(fromLinkError));
      if (generation !== undefined && resolved.link.launchIdentity !== generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The original request grant was replaced.",
        });
      const response = yield* httpClient
        .execute(
          HttpClientRequest.get(`${resolved.url}/mcp/peer-control/requests`).pipe(
            HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
          ),
        )
        .pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The request protocol could not be confirmed.",
              }),
          ),
        );
      if (response.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message:
            "The destination does not support durable requests v1; no mutation was forwarded.",
        });
      const decoded = yield* decodeRequestProtocol(
        yield* response.text.pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The request protocol response was lost.",
              }),
          ),
        ),
      ).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "The destination request protocol is incompatible; no mutation was forwarded.",
            }),
        ),
      );
      if (channels.has(`${environmentId}:${resolved.link.launchIdentity}`)) {
        const cacheKey = `${environmentId}\0${resolved.link.launchIdentity}\0${resolved.link.urls.join("\0")}`;
        requestProtocolCache.set(cacheKey, decoded);
      }
      return decoded;
    });
  const resourceHeaders = (
    resolved: PeerLinks.ResolvedPeerLink,
    envelope: PeerAuthorityEnvelope,
  ): Record<string, string> =>
    resolved.capabilities.peerAuthority === 1
      ? { [PeerAuthority.AUTHORITY_HEADER]: json(envelope) }
      : envelope.requestOwner === undefined
        ? {}
        : { [McpInvocationContext.REQUEST_OWNER_HEADER]: json(envelope.requestOwner) };
  const openViewer = Effect.fn("PeerMcpClient.openViewer")(
    function* (input: {
      request: DeviceViewerOpenInput | PreviewViewerOpenInput;
      authority: PeerAuthorityEnvelope;
    }) {
      const resolved = yield* links
        .resolve(input.request.resource.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (resolved.link.launchIdentity !== input.authority.generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The device viewer link generation was replaced.",
        });
      const purpose = input.request.resource.type === "device" ? "device-viewer" : "preview-viewer";
      const endpoint = `${resolved.url}/mcp/peer-control/${purpose}`;
      const support = yield* httpClient.get(endpoint, {
        headers: { authorization: `Bearer ${resolved.token}` },
      });
      if (support.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code:
            support.status === 401 || support.status === 403
              ? "capability_denied"
              : "invalid_request",
          message:
            "The destination does not support authenticated device viewing; no viewer was admitted.",
        });
      yield* Schema.decodeEffect(
        Schema.fromJsonString(
          input.request.resource.type === "device" ? DeviceViewerProtocol : PreviewViewerProtocol,
        ),
      )(yield* deviceViewerReply(support)).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The destination device viewer protocol is unsupported.",
            }),
        ),
      );
      if (resolved.capabilities.peerAuthority === 1)
        yield* ensureChannel(resolved, input.authority.environmentId);
      const response = yield* httpClient.execute(
        HttpClientRequest.post(endpoint).pipe(
          HttpClientRequest.setHeaders({
            authorization: `Bearer ${resolved.token}`,
            [PeerAuthority.LINK_HEADER]: json({
              environmentId: input.authority.environmentId,
              generation: input.authority.generation,
            }),
            ...resourceHeaders(resolved, input.authority),
          }),
          HttpClientRequest.setBody(HttpBody.text(json(input.request), "application/json")),
        ),
      );
      const text = yield* deviceViewerReply(response);
      if (response.status !== 200) {
        const refusal = decodeFailure(text);
        if (Option.isSome(refusal)) return yield* new OrchestratorMcpFailure(refusal.value);
        return yield* new OrchestratorMcpFailure({
          code:
            response.status === 401 || response.status === 403
              ? "capability_denied"
              : "orchestration_error",
          message: "The destination refused the device viewer.",
        });
      }
      return { origin: resolved.url, text };
    },
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
    Effect.mapError((error) =>
      isOrchestratorMcpFailure(error)
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The destination device viewer is unavailable.",
          }),
    ),
  );
  const closeViewer = Effect.fn("PeerMcpClient.closeViewer")(
    function* (
      input: { environmentId: EnvironmentId; generation: string; viewerId: string },
      purpose: "device-viewer" | "preview-viewer",
    ) {
      const resolved = yield* links
        .resolve(input.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (resolved.link.launchIdentity !== input.generation) return false;
      const response = yield* httpClient.execute(
        HttpClientRequest.post(`${resolved.url}/mcp/peer-control/${purpose}/close`).pipe(
          HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
          HttpClientRequest.setBody(
            HttpBody.text(json({ viewerId: input.viewerId }), "application/json"),
          ),
        ),
      );
      if (response.status !== 200) return false;
      return yield* decodeBoolean(yield* deviceViewerReply(response));
    },
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
    Effect.mapError(
      () =>
        // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
        new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The destination viewer could not be released.",
        }),
    ),
  );
  const openDeviceViewer: NonNullable<PeerMcpClient["Service"]["openDeviceViewer"]> = (input) =>
    openViewer(input).pipe(
      Effect.flatMap(({ origin, text }) =>
        decodeDeviceViewerAccess(text).pipe(
          Effect.map((access) => ({ origin, access })),
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The destination device viewer response is invalid.",
              }),
          ),
        ),
      ),
    );
  const openPreviewViewer: NonNullable<PeerMcpClient["Service"]["openPreviewViewer"]> = (input) =>
    openViewer(input).pipe(
      Effect.flatMap(({ origin, text }) =>
        decodePreviewViewerAccess(text).pipe(
          Effect.map((access) => ({ origin, access })),
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The destination browser viewer response is invalid.",
              }),
          ),
        ),
      ),
    );
  const closeDeviceViewer: NonNullable<PeerMcpClient["Service"]["closeDeviceViewer"]> = (input) =>
    closeViewer(input, "device-viewer");
  const closePreviewViewer: NonNullable<PeerMcpClient["Service"]["closePreviewViewer"]> = (input) =>
    closeViewer(input, "preview-viewer");
  const authorizeSavedPreview: NonNullable<PeerMcpClient["Service"]["authorizeSavedPreview"]> =
    Effect.fn("PeerMcpClient.authorizeSavedPreview")(
      function* (input) {
        const resolved = yield* links
          .resolve(input.request.environmentId)
          .pipe(Effect.mapError(fromLinkError));
        if (resolved.link.launchIdentity !== input.request.generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The original saved-preview destination grant was replaced.",
          });
        const endpoint = `${resolved.url}/mcp/peer-control/saved-preview`;
        const support = yield* httpClient.execute(
          HttpClientRequest.get(endpoint).pipe(
            HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
          ),
        );
        if (support.status === 404 || support.status === 409)
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "The destination does not support saved-preview authorization v1; no renderer or save was requested.",
          });
        if (support.status !== 200)
          return yield* new OrchestratorMcpFailure({
            code:
              support.status === 401 || support.status === 403
                ? "capability_denied"
                : "orchestration_error",
            message: "Saved-preview authority is unavailable.",
          });
        yield* decodeSavedPreviewSupport(yield* support.text).pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "The saved-preview authorization protocol is unsupported.",
              }),
          ),
        );
        if (resolved.capabilities.peerAuthority === 1)
          yield* ensureChannel(resolved, input.authority.environmentId);
        const response = yield* httpClient.execute(
          HttpClientRequest.post(endpoint).pipe(
            HttpClientRequest.setHeaders({
              authorization: `Bearer ${resolved.token}`,
              [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
              [PeerAuthority.LINK_HEADER]: json({
                environmentId: input.authority.environmentId,
                generation: input.request.generation,
              }),
              ...resourceHeaders(resolved, input.authority),
            }),
            HttpClientRequest.setBody(HttpBody.text(json(input.request), "application/json")),
          ),
        );
        const text = yield* response.text;
        if (response.status !== 200) {
          const refusal = decodeFailure(text);
          if (Option.isSome(refusal)) return yield* new OrchestratorMcpFailure(refusal.value);
          return yield* new OrchestratorMcpFailure({
            code:
              response.status === 401 || response.status === 403
                ? "capability_denied"
                : "orchestration_error",
            message: "Saved-preview authority could not be confirmed.",
          });
        }
        const result = yield* decodeSavedPreviewResult(text).pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The saved-preview authorization result is invalid.",
              }),
          ),
        );
        if (
          result.environmentId !== input.request.environmentId ||
          result.generation !== input.request.generation ||
          result.contextThreadId !== input.request.contextThreadId ||
          result.operationId !== input.request.operationId
        )
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Saved-preview authorization belongs to a different context.",
          });
        return result;
      },
      Effect.catchTags({
        HttpClientError: () =>
          Effect.fail(
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message:
                "Saved-preview authority is unavailable; no protected replay was authorized.",
            }),
          ),
      }),
    );
  const readNativeBrowserDownload: NonNullable<
    PeerMcpClient["Service"]["readNativeBrowserDownload"]
  > = (input) => {
    const refused = () =>
      new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "The native browser download is unavailable to its original reader.",
      });
    const mapFailure = () => refused();
    const request = Effect.fn("PeerMcpClient.request")(function* (offset?: number) {
      yield* input.authorize;
      const current = yield* links
        .resolve(input.resource.resource.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (current.link.launchIdentity !== input.authority.generation) return yield* refused();
      const response = yield* httpClient.execute(
        HttpClientRequest.post(`${current.url}/mcp/peer-control/attachment`).pipe(
          HttpClientRequest.setHeaders({
            authorization: `Bearer ${current.token}`,
            [PeerAuthority.LINK_HEADER]: json({
              environmentId: input.authority.environmentId,
              generation: input.authority.generation,
            }),
            ...resourceHeaders(current, input.authority),
            ...(input.limits === undefined
              ? {}
              : {
                  [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
                }),
            ...(offset === undefined
              ? { "t3-attachment-check-only": "1" }
              : { "t3-download-offset": String(offset) }),
          }),
          HttpClientRequest.setBody(HttpBody.text(json(input.resource), "application/json")),
        ),
      );
      if (
        response.status !== (offset === undefined ? 204 : 200) ||
        response.headers["t3-attachment-producer"] !== "preview" ||
        response.headers["t3-download-digest"] !== input.resource.digest ||
        response.headers["t3-download-size"] !== String(input.resource.sizeBytes)
      )
        return yield* refused();
      return response;
    });
    return Effect.gen(function* () {
      yield* input.authorize;
      const resolved = yield* links
        .resolve(input.resource.resource.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (resolved.link.launchIdentity !== input.authority.generation) return yield* refused();
      const support = yield* httpClient.execute(
        HttpClientRequest.get(`${resolved.url}/mcp/peer-control/attachment`).pipe(
          HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
        ),
      );
      if (support.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Native browser download streaming is unsupported by this peer.",
        });
      yield* deviceViewerReply(support).pipe(
        Effect.flatMap(
          Schema.decodeUnknownEffect(
            Schema.fromJsonString(
              Schema.Struct({
                version: Schema.Literal(1),
                purpose: Schema.Literal("attachment-read"),
                nativeBrowserDownloads: Schema.Literal(1),
              }),
            ),
          ),
        ),
      );
      if (resolved.capabilities.peerAuthority === 1)
        yield* ensureChannel(resolved, input.authority.environmentId);
      const authorize = request().pipe(
        Effect.asVoid,
        Effect.mapError(mapFailure),
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
      );
      yield* authorize;
      return {
        authorize,
        readBlock: Effect.fn("PeerMcpClient.readBlock")(
          function* (offset: number) {
            if (
              !Number.isSafeInteger(offset) ||
              offset < 0 ||
              offset >= input.resource.sizeBytes ||
              offset % (1024 * 1024) !== 0
            )
              return yield* refused();
            const response = yield* request(offset);
            const expected = Math.min(1024 * 1024, input.resource.sizeBytes - offset);
            const bytes = new Uint8Array(expected);
            const size = yield* response.stream.pipe(
              Stream.runFoldEffect(
                () => 0,
                (size, chunk) => {
                  if (size + chunk.byteLength > expected) return Effect.fail(refused());
                  return input.authorize.pipe(
                    Effect.andThen(
                      Effect.sync(() => {
                        bytes.set(chunk, size);
                        return size + chunk.byteLength;
                      }),
                    ),
                  );
                },
              ),
            );
            if (
              size !== expected ||
              (yield* digester.digest(Digest.sha256, bytes).pipe(Effect.map(Hex.encode))) !==
                response.headers["t3-download-block-digest"]
            )
              return yield* refused();
            yield* authorize;
            return bytes;
          },
          Effect.mapError(mapFailure),
          Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
        ),
      };
    }).pipe(
      Effect.mapError(mapFailure),
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
    );
  };
  const readAttachment: NonNullable<PeerMcpClient["Service"]["readAttachment"]> = Effect.fn(
    "PeerMcpClient.readAttachment",
  )(
    function* (input) {
      yield* input.authorize;
      const resolved = yield* links
        .resolve(input.resource.reference.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (resolved.link.launchIdentity !== input.authority.generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The attachment destination generation was replaced.",
        });
      const endpoint = `${resolved.url}/mcp/peer-control/attachment`;
      const support = yield* httpClient.execute(
        HttpClientRequest.get(endpoint).pipe(
          HttpClientRequest.setHeader("authorization", `Bearer ${resolved.token}`),
        ),
      );
      if (support.status !== 200)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Qualified attachment access is unsupported by this peer.",
        });
      yield* deviceViewerReply(support).pipe(
        Effect.flatMap(
          Schema.decodeUnknownEffect(
            Schema.fromJsonString(
              Schema.Struct({
                version: Schema.Literal(1),
                purpose: Schema.Literal("attachment-read"),
              }),
            ),
          ),
        ),
      );
      if (resolved.capabilities.peerAuthority === 1)
        yield* ensureChannel(resolved, input.authority.environmentId);
      yield* input.authorize;
      const response = yield* httpClient.execute(
        HttpClientRequest.post(endpoint).pipe(
          HttpClientRequest.setHeaders({
            authorization: `Bearer ${resolved.token}`,
            [PeerAuthority.LINK_HEADER]: json({
              environmentId: input.authority.environmentId,
              generation: input.authority.generation,
            }),
            ...resourceHeaders(resolved, input.authority),
            ...(input.limits === undefined
              ? {}
              : {
                  [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
                }),
          }),
          HttpClientRequest.setBody(HttpBody.text(json(input.resource), "application/json")),
        ),
      );
      if (response.status !== 200) {
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The qualified attachment is unavailable to its current reader.",
        });
      }
      const producer = yield* decodeValue3(response.headers["t3-attachment-producer"]);
      const state = yield* response.stream.pipe(
        Stream.runFoldEffect(
          () => ({ size: 0, chunks: new Array<Uint8Array>() }),
          (state, chunk) => {
            if (state.size + chunk.byteLength > input.resource.reference.sizeBytes)
              return Effect.fail(
                new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "The attachment exceeded its verified byte count.",
                }),
              );
            return input.authorize.pipe(
              Effect.andThen(
                Effect.sync(() => {
                  state.size += chunk.byteLength;
                  state.chunks.push(chunk);
                  return state;
                }),
              ),
            );
          },
        ),
      );
      const bytes = new Uint8Array(state.size);
      let offset = 0;
      for (const chunk of state.chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      const digest = yield* digester.digest(Digest.sha256, bytes).pipe(Effect.map(Hex.encode));
      if (
        state.size !== input.resource.reference.sizeBytes ||
        digest !== input.resource.reference.digest
      )
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The attachment bytes do not match their original manifest.",
        });
      const authorize = Effect.gen(function* () {
        yield* input.authorize;
        const current = yield* links
          .resolve(input.resource.reference.environmentId)
          .pipe(Effect.mapError(fromLinkError));
        if (current.link.launchIdentity !== input.authority.generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The attachment destination generation was replaced.",
          });
        const checked = yield* httpClient.execute(
          HttpClientRequest.post(`${current.url}/mcp/peer-control/attachment`).pipe(
            HttpClientRequest.setHeaders({
              authorization: `Bearer ${current.token}`,
              [PeerAuthority.LINK_HEADER]: json({
                environmentId: input.authority.environmentId,
                generation: input.authority.generation,
              }),
              ...resourceHeaders(current, input.authority),
              ...(input.limits === undefined
                ? {}
                : {
                    [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
                  }),
              "t3-attachment-check-only": "1",
            }),
            HttpClientRequest.setBody(HttpBody.text(json(input.resource), "application/json")),
          ),
        );
        if (checked.status !== 204 || checked.headers["t3-attachment-producer"] !== producer)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The attachment reader was retired before publication.",
          });
      }).pipe(
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
        Effect.mapError((error) =>
          error._tag === "OrchestratorMcpFailure"
            ? error
            : new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "Current attachment authority is unavailable.",
              }),
        ),
      );
      yield* authorize;
      return { bytes, authorize, producer };
    },
    Effect.provideService(FetchHttpClient.RequestInit, { redirect: "manual" }),
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Qualified attachment transport is unavailable.",
          }),
    ),
  );
  return PeerMcpClient.of({
    remoteSecretReceipt: Effect.fn("PeerMcpClient.remoteSecretReceipt")(
      function* (environmentId, generation, query) {
        const resolved = yield* links.resolve(environmentId).pipe(Effect.mapError(fromLinkError));
        if (resolved.link.launchIdentity !== generation || Option.isNone(environment))
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Receipt recovery requires its original link generation.",
          });
        const response = yield* httpClient.execute(
          HttpClientRequest.post(`${resolved.url}/mcp/peer-control/secrets/receipt`).pipe(
            HttpClientRequest.setHeaders({
              authorization: `Bearer ${resolved.token}`,
              [PeerAuthority.LINK_HEADER]: json({
                environmentId: yield* environment.value.getEnvironmentId,
                generation,
                automationVersion: 1,
              }),
            }),
            HttpClientRequest.setBody(HttpBody.text(json(query), "application/json")),
          ),
        );
        if (response.status === 204) return Option.none();
        if (response.status !== 200)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The original secret consumer receipt could not be recovered.",
          });
        return Option.some(
          yield* decodeSecretReceipt(yield* deviceViewerReply(response)).pipe(
            Effect.mapError(
              () =>
                // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: "The recovered receipt was invalid.",
                }),
            ),
          ),
        );
      },
      Effect.catchTags({
        HttpClientError: () =>
          Effect.fail(
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The receipt owner is unreachable.",
            }),
          ),
      }),
    ),
    remoteSecret: Effect.fn("PeerMcpClient.remoteSecret")(
      function* (environmentId, generation, input) {
        if (Option.isNone(secretSql))
          return yield* new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Remote secret control requires its durable source retirement owner.",
          });
        const resolved = yield* links.resolve(environmentId).pipe(Effect.mapError(fromLinkError));
        if (resolved.link.launchIdentity !== generation || Option.isNone(environment))
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The secret request link generation changed.",
          });
        const self = yield* environment.value.getEnvironmentId;
        if (input?.authority !== undefined) yield* ensureChannel(resolved, self);
        const request =
          input === undefined
            ? HttpClientRequest.get(`${resolved.url}/mcp/peer-control/secrets`)
            : HttpClientRequest.post(`${resolved.url}/mcp/peer-control/secrets`).pipe(
                HttpClientRequest.setBody(HttpBody.text(json(input.body), "application/json")),
              );
        const response = yield* httpClient.execute(
          request.pipe(
            HttpClientRequest.setHeaders({
              authorization: `Bearer ${resolved.token}`,
              [PeerAuthority.LINK_HEADER]: json({
                environmentId: self,
                generation,
                automationVersion: 1,
              }),
              ...(input?.authority === undefined
                ? {}
                : { [PeerAuthority.AUTHORITY_HEADER]: json(input.authority) }),
              ...(input?.origin === undefined
                ? {}
                : {
                    [McpInvocationContext.SECRET_ORIGIN_HEADER]: json(input.origin),
                    [McpInvocationContext.REQUEST_OWNER_HEADER]: json({
                      namespace: input.origin.namespace,
                      generation: input.origin.generation,
                    }),
                  }),
            }),
          ),
        );
        if (response.status === 403) {
          const denial = yield* deviceViewerReply(response).pipe(
            Effect.flatMap(decodeSecretDenial),
            Effect.option,
          );
          if (Option.isSome(denial))
            return yield* new OrchestratorMcpFailure({
              code: "capability_denied",
              message: `${denial.value.message} No fallback prompt was created.`,
            });
        }
        if (response.status !== 200)
          return yield* new OrchestratorMcpFailure({
            code:
              response.status === 404 || response.status === 409
                ? "invalid_request"
                : response.status === 403 || response.status === 401
                  ? "capability_denied"
                  : "orchestration_error",
            message:
              "The destination could not confirm remote secret v1; no fallback prompt was created.",
          });
        const reply = yield* deviceViewerReply(response);
        if (input === undefined) {
          const support = yield* decodeSecretSupport(reply).pipe(
            Effect.mapError(
              () =>
                // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "The destination does not support remote secret v1.",
                }),
            ),
          );
          if (
            !support.families.includes("schedule.webhook-signature") ||
            !support.consumers.includes("schedule_task")
          )
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The destination does not support this secret consumer.",
            });
          return undefined;
        }
        const current = yield* links.get(environmentId).pipe(Effect.mapError(fromLinkError));
        if (Option.isNone(current) || current.value.launchIdentity !== generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The secret reply belongs to a retired link generation.",
          });
        return yield* decodeSecretResult(reply).pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "The secret control reply was invalid.",
              }),
          ),
        );
      },
      Effect.catchTags({
        HttpClientError: () =>
          Effect.fail(
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The secret destination is unreachable.",
            }),
          ),
      }),
    ),
    readAttachment,
    readNativeBrowserDownload,
    call,
    start,
    drainSecretRetirements: deliverSecretRetirements.pipe(
      Effect.asVoid,
      Effect.mapError(secretRetirementFailure),
    ),
    drainAutomationDisables,
    requirePendingRequests: Effect.fn("PeerMcpClient.requirePendingRequests")(
      (environmentId, generation) =>
        lifecycleRequest(environmentId, generation, undefined, true).pipe(
          Effect.flatMap(decodeLifecycleVersion),
          Effect.asVoid,
          Effect.mapError((error) =>
            error._tag === "OrchestratorMcpFailure"
              ? error
              : new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "The peer does not support verified pending request actions.",
                }),
          ),
        ),
    ),
    requireTaskLifecycle,
    taskLifecycle,
    settledTasks,
    uploadAttachment,
    requireRequestProtocol,
    authorizeSavedPreview,
    openDeviceViewer,
    closeDeviceViewer,
    openPreviewViewer,
    closePreviewViewer,
  });
});

export const layer = Layer.effect(PeerMcpClient, make);

/**
 * The client built over the runtime services that own the environment identity
 * and the threads parent notices land in. The client reads both as optional
 * services, so built below the runtime it still type-checks and fails only on
 * its first remote call.
 */
export const layerOver = <ROut, E, RIn>(
  runtime: Layer.Layer<
    ROut | ServerEnvironment.ServerEnvironment | Threads.ThreadManagementService,
    E,
    RIn
  >,
) => layer.pipe(Layer.provide(PeerNoticeDelivery.layer), Layer.provideMerge(runtime));

const isOrchestratorMcpFailure = Schema.is(OrchestratorMcpFailure);
const decodeBoolean = Schema.decodeEffect(Schema.fromJsonString(Schema.Boolean));

const decodeDeviceViewerAccess = Schema.decodeEffect(Schema.fromJsonString(DeviceViewerAccess));

const decodePreviewViewerAccess = Schema.decodeEffect(Schema.fromJsonString(PreviewViewerAccess));
const decodeValue3 = Schema.decodeUnknownEffect(Schema.Literals(["device", "preview"]));
