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
import * as PubSub from "effect/PubSub";
import type * as Scope from "effect/Scope";
import * as Schema from "effect/Schema";
import * as HttpBody from "effect/http/HttpBody";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import * as ToolFailures from "../mcp/ToolFailures.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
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
      readonly generation: string;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
    }) => Effect.Effect<
      { readonly origin: string; readonly access: DeviceViewerAccess },
      OrchestratorMcpFailure
    >;
    readonly openPreviewViewer?: (input: {
      request: PreviewViewerOpenInput;
      readonly generation: string;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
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
      readonly generation: string;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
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
      readonly generation: string;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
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
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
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
      readonly sourceEnvironmentId?: EnvironmentId;
      readonly secretOrigin?: RemoteSecretOrigin | undefined;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
      readonly taskId?: import("@t3tools/contracts/baseSchemas").NodeId | undefined;
      /** Reports this tool's HTTP handoff and decoded final refusal, excluding negotiation. */
      readonly onDispatch?: (stage: PeerDispatchStage) => void;
    }) => Effect.Effect<S["Type"], OrchestratorMcpFailure>;
  }
>()("t3/peer/PeerMcpClient") {}

/**
 * Set around calls this server makes with no user behind them: neither they nor their handshake
 * renew the link. Only for peers with the `delegationClaims` capability; older ones renew anyway.
 */
export const KeepLinkExpiry = Context.Reference<boolean>("t3/peer/PeerMcpClient/KeepLinkExpiry", {
  defaultValue: () => false,
});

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

/** What is known about a lost transport. `unreachable` names the peer and the addresses that stayed silent. */
const TransportLoss = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("unreachable"),
    label: Schema.String,
    urls: Schema.Array(Schema.String),
  }),
  Schema.Struct({ kind: Schema.Literal("sessionNotStarted") }),
  Schema.Struct({ kind: Schema.Literal("replyLost") }),
  Schema.Struct({
    kind: Schema.Literal("gateway"),
    status: Schema.Number,
    toolRequestSent: Schema.Boolean,
  }),
]);
type TransportLoss = typeof TransportLoss.Type;

const NOT_RUN = "The call did not run there.";
const MAY_HAVE_RUN = "The call may still have run there.";

/** What happened and whether the call can have run there, in words a user reads too. */
const diagnose = (loss: TransportLoss) => {
  switch (loss.kind) {
    case "unreachable":
      return `${PeerLinks.didNotAnswer(loss)} It may be offline or asleep, or its address may have changed, and the call did not run there.`;
    case "sessionNotStarted":
      return `The linked environment answered a reachability check, then did not start a session. It may be waking up or restarting. ${NOT_RUN}`;
    case "replyLost":
      return `The connection to the linked environment dropped before its reply arrived. ${MAY_HAVE_RUN}`;
    case "gateway":
      return `The linked environment's address answered HTTP ${loss.status} instead of T3 Code. That is usually a tunnel or proxy in front of it reporting that T3 Code there is down, restarting, or took too long. ${loss.toolRequestSent ? MAY_HAVE_RUN : NOT_RUN}`;
  }
};

/** What the agent that asked should do next. A user is never shown this. */
const advise = (loss: TransportLoss) => {
  if (loss.kind === "unreachable") {
    return "Retrying right away rarely helps: go on with other work and try again later, or tell the user it is unreachable.";
  }
  return loss.kind === "replyLost" || (loss.kind === "gateway" && loss.toolRequestSent)
    ? "Retry a read once. Do not repeat a send or launch unless reading there shows it did not arrive; if you cannot tell, tell the user the outcome is unknown."
    : "Retry once in a moment; if it fails again, tell the user instead of retrying.";
};

/**
 * A lost transport. Its `message` is for the agent that asked: what kind of failure it was,
 * whether the call can have run there, and whether to retry. `diagnosis` is the same without
 * the retry advice, for a user. All stay `orchestration_error`, which `RemoteDelegation`
 * already follows again.
 */
export class PeerTransportFailure extends OrchestratorMcpFailure.extend<PeerTransportFailure>(
  "PeerTransportFailure",
)({ loss: TransportLoss, cause: Schema.optionalKey(Schema.Defect()) }) {
  /** `cause` is the link error behind an unreachable peer; the other losses name no error. */
  static from(loss: TransportLoss, cause?: PeerLinkError) {
    return ToolFailures.atStage(
      new PeerTransportFailure({
        code: "orchestration_error",
        message: `${diagnose(loss)} ${advise(loss)}`,
        loss,
        ...(cause === undefined ? {} : { cause }),
      }),
      loss.kind === "unreachable"
        ? "discovery"
        : loss.kind === "sessionNotStarted"
          ? "handshake"
          : loss.kind === "replyLost"
            ? "reply_lost"
            : loss.toolRequestSent
              ? "gateway_after_send"
              : "gateway_before_send",
    );
  }
  get diagnosis() {
    return diagnose(this.loss);
  }
}
export const isPeerTransportFailure = Schema.is(PeerTransportFailure);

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
export const fromLinkError = (error: PeerLinkError) =>
  PeerLinks.isLinkedPeerSilent(error)
    ? // No address answered as this peer, so the token never left.
      PeerTransportFailure.from(
        { kind: "unreachable", label: error.label, urls: error.urls },
        error,
      )
    : ToolFailures.atStage(
        new OrchestratorMcpFailure({
          code:
            error.reason === "unknown_link"
              ? "invalid_request"
              : error.reason === "expired" || error.reason === "incompatible"
                ? "capability_denied"
                : "orchestration_error",
          message: error.message,
        }),
        "discovery",
      );

/** A peer whose links are off, by policy or an older one's Labs beta. Not final: a task there resumes once they are on. */
const linkedEnvironmentsOffThere = ToolFailures.orchestrationFailure(
  "peer_refusal",
  "The linked environment has linked environments turned off, by its organization's policy or, on an older version, in its Settings → Labs.",
);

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
  const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const changes = yield* Effect.serviceOption(PeerLinkEvents.PeerLinkEvents);
  // One MCP session per peer and address, reused across calls. The peer keeps
  // sessions in memory, so a restart there answers 404 and we start a new one.
  const sessions = yield* Ref.make<ReadonlyMap<string, string>>(new Map());

  const sourceHeaders = (environmentId: EnvironmentId, generation: string) => ({
    [McpInvocationContext.PEER_LINK_HEADER]: json({ environmentId, generation }),
  });
  const resourceHeaders = Effect.fnUntraced(function* (
    resolved: PeerLinks.ResolvedPeerLink,
    requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"],
  ) {
    if (Option.isNone(environment))
      return yield* new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: "The local environment identity is unavailable.",
      });
    return {
      authorization: `Bearer ${resolved.token}`,
      ...sourceHeaders(yield* environment.value.getEnvironmentId, resolved.link.launchIdentity),
      ...(requestOwner === undefined
        ? {}
        : { [McpInvocationContext.REQUEST_OWNER_HEADER]: json(requestOwner) }),
    };
  });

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
      callHeaders: Record<string, string>,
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
        callHeaders,
      );
      const sessionId = initialized.headers["mcp-session-id"];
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
        return yield* ToolFailures.atStage(
          new OrchestratorMcpFailure({
            code: initialized.status === 401 ? "capability_denied" : "orchestration_error",
            message:
              initialized.status === 401
                ? "The linked environment no longer accepts this link. It may have been revoked there; link it again."
                : `The linked environment refused to start an MCP session (HTTP ${initialized.status}).`,
          }),
          "handshake",
        );
      }
      yield* recordLinkExpiry(link, initialized.headers);
      const notified = yield* post(
        url,
        token,
        { jsonrpc: "2.0", method: "notifications/initialized" },
        { ...callHeaders, "mcp-session-id": sessionId, "mcp-protocol-version": PROTOCOL_VERSION },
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

  const deliverSecretRetirements = Effect.gen(function* () {
    if (Option.isNone(secretSql) || Option.isNone(environment)) return null;
    const sql = secretSql.value;
    const initialized = yield* sql<{
      name: string;
    }>`SELECT name FROM sqlite_master WHERE name='remote_secret_obligations'`;
    if (initialized.length === 0) return null;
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
        if (links.resolveSecretRecovery === undefined) return;
        const resolved = yield* links
          .resolveSecretRecovery(row.environment_id, row.generation)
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
    if (pending.length !== 0) return (yield* Clock.currentTimeMillis) + 2_000;
    const [next] = yield* sql<{
      deadline: number | null;
    }>`SELECT min(min(r.expires_at,coalesce(round(unixepoch(p.expires_at,'subsec')*1000),r.expires_at))) AS deadline FROM remote_secret_obligations r LEFT JOIN peer_environment_links p ON p.environment_id=r.environment_id WHERE r.pending=0 AND r.ack_json IS NULL`;
    return next?.deadline ?? null;
  });
  const start = forkParked(
    Effect.scoped(
      Effect.gen(function* () {
        const wakeups = Option.isSome(changes) ? yield* changes.value.subscribe : undefined;
        const wait = wakeups === undefined ? Effect.never : PubSub.take(wakeups);
        return yield* Effect.forever(
          Effect.gen(function* () {
            const deadline = yield* deliverSecretRetirements;
            if (deadline === null) return yield* wait;
            yield* wait.pipe(
              Effect.timeoutOption(Math.max(0, deadline - (yield* Clock.currentTimeMillis))),
            );
          }).pipe(
            Effect.catch(() =>
              Effect.logWarning("Remote secret retirement is unavailable; retrying.").pipe(
                Effect.andThen(Effect.sleep("2 seconds")),
              ),
            ),
          ),
        );
      }),
    ),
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
      const source =
        input.sourceEnvironmentId ??
        (Option.isSome(environment) ? yield* environment.value.getEnvironmentId : undefined);
      const callHeaders: Record<string, string> = {
        [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
        ...(source === undefined ? {} : sourceHeaders(source, resolved.link.launchIdentity)),
        ...((yield* KeepLinkExpiry) ? { [McpInvocationContext.KEEP_LINK_EXPIRY_HEADER]: "1" } : {}),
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
      const sessionKey = `${input.environmentId} ${resolved.url} ${resolved.link.launchIdentity}`;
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
              ...callHeaders,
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
      const sessionId = existing ?? (yield* openSession(resolved, callHeaders));
      // The initialized session outlives a tool request, including a long wait or cancellation.
      if (existing === undefined) {
        yield* Ref.update(sessions, (current) => new Map(current).set(sessionKey, sessionId));
      }

      let response = yield* callOnce(sessionId);
      if (response.status === 404) {
        const renewed = yield* openSession(resolved, callHeaders);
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
        return yield* ToolFailures.orchestrationFailure(
          "peer_response",
          `The linked environment answered HTTP ${response.status}.`,
        );
      }
      yield* recordLinkExpiry(resolved.link, response.headers);
      const body = yield* decodeToolCallResponse(
        responseJson(response.headers["content-type"], yield* response.text),
      ).pipe(
        Effect.mapError(() =>
          ToolFailures.orchestrationFailure(
            "peer_response",
            "The linked environment answered in an unexpected shape.",
          ),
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
        return yield* ToolFailures.orchestrationFailure(
          "peer_response",
          "The linked environment returned no result.",
        );
      }
      const text = body.result.content.map((part) => part.text ?? "").join("");
      if (body.result.isError === true) {
        // A refusal keeps the peer's own code, so the agent sees why it was refused.
        const refused =
          input.tool === "t3_thread_launch" ? decodeLaunchFailure(text) : decodeFailure(text);
        return {
          result: Result.fail(
            refused._tag === "Some"
              ? ToolFailures.atStage(new OrchestratorMcpFailure(refused.value), "peer_refusal")
              : ToolFailures.orchestrationFailure(
                  "peer_refusal",
                  text || "The linked environment refused the call.",
                ),
          ),
          sends,
          status: response.status,
        };
      }
      const success = Schema.fromJsonString(input.success);
      const decoded = yield* Schema.decodeEffect(success)(
        body.result.structuredContent === undefined ? text : json(body.result.structuredContent),
      ).pipe(
        Effect.mapError(() =>
          ToolFailures.orchestrationFailure(
            "peer_response",
            "The linked environment's answer did not match this version. Update both environments.",
          ),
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
          // The peer answered the reachability check, then no session started.
          PeerSessionNotStarted: () =>
            Effect.fail(PeerTransportFailure.from({ kind: "sessionNotStarted" })),
          // A 5xx is mostly a tunnel or proxy speaking for a peer behind it, such as Cloudflare's 524.
          PeerGatewayError: ({ status, toolRequestSent }) =>
            Effect.fail(PeerTransportFailure.from({ kind: "gateway", status, toolRequestSent })),
          // Past the handshake, so the tool request left before the transport dropped.
          HttpClientError: () => Effect.fail(PeerTransportFailure.from({ kind: "replyLost" })),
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
            ...sourceHeaders(self, resolved.link.launchIdentity),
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
      const resolved = yield* links.resolve(environmentId).pipe(Effect.mapError(fromLinkError));
      if (generation !== undefined && resolved.link.launchIdentity !== generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The original request grant was replaced.",
        });
      const response = yield* httpClient
        .execute(
          HttpClientRequest.get(`${resolved.url}/mcp/peer-control/requests`).pipe(
            HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
      return yield* decodeRequestProtocol(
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
    });
  const openViewer = Effect.fn("PeerMcpClient.openViewer")(
    function* (input: {
      request: DeviceViewerOpenInput | PreviewViewerOpenInput;
      readonly generation: string;
      readonly requestOwner?: McpInvocationContext.McpInvocationScope["requestOwner"];
    }) {
      const resolved = yield* links
        .resolve(input.request.resource.environmentId)
        .pipe(Effect.mapError(fromLinkError));
      if (resolved.link.launchIdentity !== input.generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The device viewer link generation was replaced.",
        });
      const purpose = input.request.resource.type === "device" ? "device-viewer" : "preview-viewer";
      const endpoint = `${resolved.url}/mcp/peer-control/${purpose}`;
      const support = yield* httpClient.get(endpoint, {
        headers: yield* resourceHeaders(resolved),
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
      const response = yield* httpClient.execute(
        HttpClientRequest.post(endpoint).pipe(
          HttpClientRequest.setHeaders(yield* resourceHeaders(resolved, input.requestOwner)),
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
          HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
            HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
        const response = yield* httpClient.execute(
          HttpClientRequest.post(endpoint).pipe(
            HttpClientRequest.setHeaders({
              ...(yield* resourceHeaders(resolved, input.requestOwner)),
              [McpInvocationContext.MODE_LIMIT_HEADER]: `${input.limits.runtimeMode}/${input.limits.interactionMode}`,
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
      if (current.link.launchIdentity !== input.generation) return yield* refused();
      const response = yield* httpClient.execute(
        HttpClientRequest.post(`${current.url}/mcp/peer-control/attachment`).pipe(
          HttpClientRequest.setHeaders({
            ...(yield* resourceHeaders(current, input.requestOwner)),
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
      if (resolved.link.launchIdentity !== input.generation) return yield* refused();
      const support = yield* httpClient.execute(
        HttpClientRequest.get(`${resolved.url}/mcp/peer-control/attachment`).pipe(
          HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
      if (resolved.link.launchIdentity !== input.generation)
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: "The attachment destination generation was replaced.",
        });
      const endpoint = `${resolved.url}/mcp/peer-control/attachment`;
      const support = yield* httpClient.execute(
        HttpClientRequest.get(endpoint).pipe(
          HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
      yield* input.authorize;
      const response = yield* httpClient.execute(
        HttpClientRequest.post(endpoint).pipe(
          HttpClientRequest.setHeaders({
            ...(yield* resourceHeaders(resolved, input.requestOwner)),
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
        if (current.link.launchIdentity !== input.generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The attachment destination generation was replaced.",
          });
        const checked = yield* httpClient.execute(
          HttpClientRequest.post(`${current.url}/mcp/peer-control/attachment`).pipe(
            HttpClientRequest.setHeaders({
              ...(yield* resourceHeaders(current, input.requestOwner)),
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
        if (resolved.link.launchIdentity !== generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Receipt recovery requires its original link generation.",
          });
        const response = yield* httpClient.execute(
          HttpClientRequest.post(`${resolved.url}/mcp/peer-control/secrets/receipt`).pipe(
            HttpClientRequest.setHeaders(yield* resourceHeaders(resolved)),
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
        if (resolved.link.launchIdentity !== generation)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "The secret request link generation changed.",
          });
        const request =
          input === undefined
            ? HttpClientRequest.get(`${resolved.url}/mcp/peer-control/secrets`)
            : HttpClientRequest.post(`${resolved.url}/mcp/peer-control/secrets`).pipe(
                HttpClientRequest.setBody(HttpBody.text(json(input.body), "application/json")),
              );
        const response = yield* httpClient.execute(
          request.pipe(
            HttpClientRequest.setHeaders({
              ...(yield* resourceHeaders(resolved)),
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
 * and delegated task state. The client reads both as optional
 * services, so built below the runtime it still type-checks and fails only on
 * its first remote call.
 */
export const layerOver = <ROut, E, RIn>(
  runtime: Layer.Layer<
    ROut | ServerEnvironment.ServerEnvironment | Threads.ThreadManagementService,
    E,
    RIn
  >,
) => layer.pipe(Layer.provideMerge(runtime));

const isOrchestratorMcpFailure = Schema.is(OrchestratorMcpFailure);
const decodeBoolean = Schema.decodeEffect(Schema.fromJsonString(Schema.Boolean));

const decodeDeviceViewerAccess = Schema.decodeEffect(Schema.fromJsonString(DeviceViewerAccess));

const decodePreviewViewerAccess = Schema.decodeEffect(Schema.fromJsonString(PreviewViewerAccess));
const decodeValue3 = Schema.decodeUnknownEffect(Schema.Literals(["device", "preview"]));
