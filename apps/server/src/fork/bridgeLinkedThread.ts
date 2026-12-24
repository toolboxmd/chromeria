/**
 * The promachos-imsg bridge holds an environment session, which `/mcp` rejects.
 * This route is how that session reads and messages a thread on a linked
 * environment. MCP client tokens stay on `/mcp`; the peer tools do the send.
 */
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  OrchestratorMcpClientRequestId,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import { sha256 } from "@noble/hashes/sha2";
import * as ByteSize from "effect/ByteSize";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";

const PREFIX = "/api/orchestration/linked-threads";
const PATH = new RegExp(`^${PREFIX}/([^/]+)/([^/]+)$`);
const MAX_BODY = 200_000;
const MAX_TEXT = 120_000;

const limits = {
  runtimeMode: "full-access",
  interactionMode: "default",
} as const satisfies PeerMcpClient.PeerCallLimits;

const ReadResult = Schema.Struct({
  thread: Schema.Struct({
    threadId: ThreadId,
    archived: Schema.Boolean,
    readOnly: Schema.optional(Schema.Literal(true)),
  }),
});
const SendResult = Schema.Struct({
  threadId: ThreadId,
  messageId: Schema.String,
  delivery: Schema.String,
});
const SendBody = Schema.Struct({
  text: Schema.String,
  clientRequestId: OrchestratorMcpClientRequestId,
});
const isPeerFailure = Schema.is(OrchestratorMcpFailure);
const decodeSendBody = Schema.decodeUnknownEffect(SendBody);

// Receipts on the destination are one namespace for the shared peer session.
// Binding the id to the calling session keeps another session's retry from replaying or rejecting this send.
const peerRequestId = (sessionId: string, clientRequestId: string) =>
  Hex.encode(sha256(new TextEncoder().encode(`${sessionId}\0${clientRequestId}`)));

const json = (status: number, body: unknown) =>
  HttpServerResponse.jsonUnsafe(body, { status, headers: { "cache-control": "no-store" } });

const reason = (status: number, code: string) => json(status, { reason: code });

const decodeSegment = (value: string) => {
  try {
    return decodeURIComponent(value);
  } catch {
    return undefined;
  }
};

export const layer = HttpRouter.use((router) =>
  Effect.gen(function* () {
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    const links = yield* PeerLinks.PeerLinks;
    const peers = yield* PeerMcpClient.PeerMcpClient;
    const identity = yield* ServerEnvironment.ServerEnvironmentIdentity;

    const session = Effect.fn("bridgeLinkedThread.session")(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      return yield* auth
        .authenticateHttpRequest(request)
        .pipe(Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, () => Effect.undefined));
    });

    const targetOf = Effect.fn("bridgeLinkedThread.targetOf")(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const url = HttpServerRequest.toURL(request);
      if (Option.isNone(url)) return reason(400, "invalid_target");
      const match = PATH.exec(url.value.pathname);
      const environmentId = match === null ? undefined : decodeSegment(match[1] ?? "");
      const threadId = match === null ? undefined : decodeSegment(match[2] ?? "");
      if (
        environmentId === undefined ||
        threadId === undefined ||
        environmentId.length === 0 ||
        environmentId.length > 256 ||
        threadId.length === 0 ||
        threadId.length > 2048 ||
        environmentId.includes("/") ||
        threadId.includes("/")
      ) {
        return reason(400, "invalid_target");
      }
      const local = yield* identity.getEnvironmentId;
      if (environmentId === local) return reason(400, "local_environment");
      if (links.disabled !== undefined) return reason(403, "links_disabled");
      const stored = yield* links
        .get(EnvironmentId.make(environmentId))
        .pipe(Effect.orElseSucceed(() => "unavailable" as const));
      if (stored === "unavailable") return reason(503, "link_unavailable");
      if (Option.isNone(stored)) return reason(404, "environment_not_linked");
      return {
        environmentId: EnvironmentId.make(environmentId),
        threadId: ThreadId.make(threadId),
      };
    });

    const readThread = Effect.fn("bridgeLinkedThread.readThread")(function* (target: {
      readonly environmentId: EnvironmentId;
      readonly threadId: ThreadId;
    }) {
      const read = yield* peers
        .call({
          environmentId: target.environmentId,
          tool: "t3_thread_read",
          arguments: { threadId: target.threadId },
          limits,
          success: ReadResult,
        })
        .pipe(Effect.result);
      if (read._tag === "Failure") {
        const error = read.failure;
        if (isPeerFailure(error) && error.code === "thread_not_found") {
          return reason(404, "thread_not_found");
        }
        return reason(502, "peer_failed");
      }
      if (read.success.thread.threadId !== target.threadId) {
        return reason(502, "peer_failed");
      }
      if (read.success.thread.archived) return reason(409, "thread_archived");
      if (read.success.thread.readOnly === true) return reason(409, "thread_read_only");
      return read.success.thread;
    });

    const handle = Effect.fnUntraced(function* (send: boolean) {
      const admitted = yield* session();
      if (admitted === undefined) return reason(401, "unauthorized");
      const scope = send ? AuthOrchestrationOperateScope : AuthOrchestrationReadScope;
      if (!admitted.scopes.includes(scope)) return reason(403, "scope_required");
      const target = yield* targetOf();
      if (HttpServerResponse.isHttpServerResponse(target)) return target;
      // A bad POST must not reach the peer. An unavailable peer would otherwise hide invalid_body.
      let body: typeof SendBody.Type | undefined;
      if (send) {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const raw = yield* request.json.pipe(
          Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(MAX_BODY)),
          Effect.option,
        );
        if (Option.isNone(raw)) return reason(400, "invalid_body");
        const decoded = yield* decodeSendBody(raw.value).pipe(Effect.option);
        if (
          Option.isNone(decoded) ||
          decoded.value.text.trim().length === 0 ||
          decoded.value.text.length > MAX_TEXT
        ) {
          return reason(400, "invalid_body");
        }
        if (admitted.sessionId.length === 0) return reason(401, "unauthorized");
        body = decoded.value;
      }
      const thread = yield* readThread(target);
      if (HttpServerResponse.isHttpServerResponse(thread)) return thread;
      if (!send || body === undefined) {
        return json(200, {
          threadId: thread.threadId,
          archived: false,
          readOnly: false,
        });
      }
      const sent = yield* peers
        .call({
          environmentId: target.environmentId,
          tool: "t3_thread_send",
          arguments: {
            threadId: target.threadId,
            message: body.text,
            mode: "auto",
            clientRequestId: peerRequestId(admitted.sessionId, body.clientRequestId),
          },
          limits,
          success: SendResult,
        })
        .pipe(Effect.result);
      if (sent._tag === "Failure") {
        const error = sent.failure;
        if (!isPeerFailure(error)) return reason(502, "peer_failed");
        if (error.code === "thread_not_found") return reason(404, "thread_not_found");
        if (error.code === "thread_not_sendable") return reason(409, "thread_not_sendable");
        return reason(502, "peer_failed");
      }
      if (sent.success.threadId !== target.threadId) return reason(502, "peer_failed");
      return json(200, {
        threadId: sent.success.threadId,
        messageId: sent.success.messageId,
        delivery: sent.success.delivery,
      });
    });

    // One trailing wildcard: the router rejects a star that is not last, and the handler checks the two segments.
    yield* router.add("GET", `${PREFIX}/*`, handle(false));
    yield* router.add("POST", `${PREFIX}/*`, handle(true));
  }),
);
