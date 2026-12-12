import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  mergeRemoteSnapshotFirstObservedAt,
  NodeId,
  OrchestratorMcpFailure,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { Tool, Toolkit } from "effect/ai";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientError, HttpClientResponse } from "effect/http";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";
import { descriptorOf, layerLinkingEnvironment, linkTo, servePeer } from "./PeerLinks.testkit.ts";
import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";

const Result = Schema.Struct({ modes: Schema.String });
const toolkit = Toolkit.make(
  Tool.make("probe", {
    description: "Returns this request's mode limits.",
    success: Result,
    failure: OrchestratorMcpFailure,
    failureMode: "return",
    dependencies: [McpInvocationContext.McpInvocationContext],
  }),
  Tool.make("hold", {
    description: "Holds a tool request open.",
    success: Result,
    failure: OrchestratorMcpFailure,
    failureMode: "return",
    dependencies: [McpInvocationContext.McpInvocationContext],
  }),
  Tool.make("refuse", {
    description: "Refuses the call.",
    success: Result,
    failure: OrchestratorMcpFailure,
    failureMode: "return",
  }),
);

/** The calling environment, as the mocked links see it. */
const layerHere = Layer.mock(ServerEnvironment.ServerEnvironment)({
  getDescriptor: Effect.succeed(descriptorOf("environment-a", "A")),
  getEnvironmentId: Effect.succeed(EnvironmentId.make("environment-a")),
});

/** One `probe` call to a linked peer at a remote address, answered by `http`. */
const probeThrough = Effect.fn(function* (
  http: HttpClient.HttpClient,
  links: Partial<PeerLinks.PeerLinks["Service"]> = {},
) {
  const box = descriptorOf("environment-box", "Box");
  const context = yield* Layer.build(
    PeerMcpClient.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(HttpClient.HttpClient, http),
          layerHere,
          Layer.mock(PeerLinks.PeerLinks)({
            resolve: () =>
              Effect.succeed({
                link: {
                  environmentId: box.environmentId,
                  label: box.label,
                  urls: ["https://peer.example"],
                  access: "auto",
                  linkedAt: DateTime.makeUnsafe(0),
                  expiresAt: DateTime.makeUnsafe(1),
                  lastReachedAt: null,
                  lastError: null,
                  launchIdentity: "fixture",
                },
                url: "https://peer.example",
                token: "fixture",
                capabilities: box.capabilities,
              }),
            recordOutcome: () => Effect.void,
            ...links,
          }),
        ),
      ),
    ),
  );
  return Context.get(context, PeerMcpClient.PeerMcpClient).call({
    environmentId: box.environmentId,
    tool: "probe",
    arguments: {},
    limits: { runtimeMode: "approval-required", interactionMode: "plan" },
    success: Result,
  });
});

const probeResult = JSON.stringify({
  result: { content: [{ type: "text", text: '{"modes":"approval-required/plan"}' }] },
});
const refusal = new OrchestratorMcpFailure({
  code: "thread_not_found",
  message: "Thread thread-gone was not found.",
});

it.effect.each([false])(
  "reuses an initialized session before its first call finishes (cancelled: %s)",
  (cancelFirst) =>
    Effect.scoped(
      Effect.gen(function* () {
        const entered = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const modes = McpInvocationContext.McpInvocationContext.pipe(
          Effect.map((scope) => {
            const ceiling = McpInvocationContext.clientModeCeiling(scope.client);
            return { modes: `${ceiling.runtimeMode}/${ceiling.interactionMode}` };
          }),
        );
        const handlers = McpToolAccess.toLayer(toolkit, {
          probe: McpToolAccess.reads(() => modes),
          refuse: McpToolAccess.reads(() => Effect.fail(refusal)),
          hold: McpToolAccess.reads(() =>
            Deferred.succeed(entered, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.andThen(modes),
            ),
          ),
        });
        const box = descriptorOf("environment-box", "Box");
        const b = yield* servePeer(box, McpHttpServer.toolkitRegistration(toolkit, handlers));
        const context = yield* Layer.build(
          layerLinkingEnvironment(descriptorOf("environment-a", "A")),
        );
        const links = Context.get(context, PeerLinks.PeerLinks);
        const client = Context.get(context, PeerMcpClient.PeerMcpClient);
        yield* linkTo(links, b);
        const held = yield* client
          .call({
            environmentId: box.environmentId,
            tool: "hold",
            arguments: {},
            limits: { runtimeMode: "full-access", interactionMode: "default" },
            success: Result,
          })
          .pipe(Effect.forkScoped);
        yield* Deferred.await(entered);
        if (cancelFirst) yield* Fiber.interrupt(held);
        const before = (yield* Ref.get(b.bearers)).length;
        expect(
          yield* client.call({
            environmentId: box.environmentId,
            tool: "probe",
            arguments: {},
            limits: { runtimeMode: "approval-required", interactionMode: "plan" },
            success: Result,
          }),
        ).toEqual({ modes: "approval-required/plan" });
        // One tool POST; no second initialize or initialized notification.
        expect((yield* Ref.get(b.bearers)).length - before).toBe(1);
        yield* Deferred.succeed(release, undefined);
        if (!cancelFirst) expect(yield* Fiber.join(held)).toEqual({ modes: "auto/default" });
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
);

const decodeProbeRequest = Schema.decodeUnknownEffect(
  Schema.Struct({
    params: Schema.optional(Schema.Struct({ name: Schema.optional(Schema.String) })),
  }),
);

it.layer(NodeCrypto.layer)("peer MCP client", (it) => {
  it.effect(
    "keeps the expiry the peer answers with, so a used link outlives its first 30 days",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const handlers = McpToolAccess.toLayer(toolkit, {
            probe: McpToolAccess.reads(() => Effect.succeed({ modes: "" })),
            hold: McpToolAccess.reads(() => Effect.succeed({ modes: "" })),
            refuse: McpToolAccess.reads(() => Effect.fail(refusal)),
          });
          const box = descriptorOf("environment-box", "Box");
          const peerDatabase = yield* Layer.build(Sqlite.layerMemory);
          const b = yield* servePeer(box, McpHttpServer.toolkitRegistration(toolkit, handlers), {
            database: Layer.succeedContext(peerDatabase),
          });
          const context = yield* Layer.build(
            layerLinkingEnvironment(descriptorOf("environment-a", "A")),
          );
          const links = Context.get(context, PeerLinks.PeerLinks);
          const client = Context.get(context, PeerMcpClient.PeerMcpClient);
          const linked = yield* linkTo(links, b);
          const day = 24 * 60 * 60 * 1000;
          const linkedAt = linked.linkedAt.epochMilliseconds;
          // Pairing-code links never expire; session-approved or upstream-issued ones last 30 days.
          const finite = DateTime.formatIso(DateTime.makeUnsafe(linkedAt + 30 * day));
          const linkSession = (yield* b.linkedSessions)[0]!.sessionId;
          yield* Context.get(peerDatabase, SqlClient.SqlClient)`
            UPDATE auth_sessions SET expires_at = ${finite} WHERE session_id = ${linkSession}
          `;
          yield* Context.get(context, SqlClient.SqlClient)`
            UPDATE peer_environment_links SET expires_at = ${finite}
          `;
          const call = client.call({
            environmentId: box.environmentId,
            tool: "probe",
            arguments: {},
            limits: { runtimeMode: "full-access", interactionMode: "default" },
            success: Result,
          });
          const storedExpiry = links
            .get(box.environmentId)
            .pipe(
              Effect.map((link) =>
                link._tag === "Some" ? link.value.expiresAt.epochMilliseconds : 0,
              ),
            );
          const expiryThere = b.linkedSessions.pipe(
            Effect.map((sessions) => sessions[0]?.expiresAt.epochMilliseconds),
          );
          expect(yield* storedExpiry).toBe(linkedAt + 30 * day);

          yield* TestClock.adjust("20 days");
          yield* call;
          expect(yield* expiryThere).toBe(linkedAt + 50 * day);
          expect(yield* storedExpiry).toBe(linkedAt + 50 * day);

          yield* TestClock.adjust("20 days");
          expect(yield* call).toEqual({ modes: "" });
          expect(yield* storedExpiry).toBe(linkedAt + 70 * day);

          // Idle for the whole window, the link expires on both sides.
          yield* TestClock.adjust("30 days");
          expect((yield* call.pipe(Effect.flip)).code).toBe("capability_denied");
          expect((yield* links.list)[0]?.status).toBe("expired");
          expect(yield* b.linkedSessions).toEqual([]);
        }),
      ).pipe(Effect.provide(layerLoopbackServerTest)),
  );

  it.effect("does not follow mutation POST redirects below the dispatch observer", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const redirected = yield* Ref.make(0);
        const middleware = HttpRouter.middleware(
          (handle) =>
            Effect.gen(function* () {
              const request = yield* HttpServerRequest.HttpServerRequest;
              if (request.url === "/redirected-mutation") {
                yield* Ref.update(redirected, (count) => count + 1);
                return HttpServerResponse.jsonUnsafe({
                  result: { content: [{ type: "text", text: '{"modes":"redirected"}' }] },
                });
              }
              if (request.url === "/mcp" && request.method === "POST") {
                const input = yield* decodeProbeRequest(yield* request.json).pipe(Effect.orDie);
                if (input.params?.name === "probe")
                  return HttpServerResponse.redirect("/redirected-mutation", { status: 307 });
              }
              return yield* handle;
            }),
          { global: true },
        );
        const handlers = McpToolAccess.toLayer(toolkit, {
          probe: McpToolAccess.reads(() => Effect.succeed({ modes: "" })),
          hold: McpToolAccess.reads(() => Effect.succeed({ modes: "" })),
          refuse: McpToolAccess.reads(() => Effect.fail(refusal)),
        });
        const box = descriptorOf("environment-box", "Box");
        const b = yield* servePeer(
          box,
          McpHttpServer.toolkitRegistration(toolkit, handlers).pipe(Layer.provide(middleware)),
        );
        const context = yield* layerLinkingEnvironment(descriptorOf("environment-a", "A")).pipe(
          Layer.build,
        );
        yield* linkTo(Context.get(context, PeerLinks.PeerLinks), b);
        const result = yield* Context.get(context, PeerMcpClient.PeerMcpClient)
          .call({
            environmentId: box.environmentId,
            tool: "probe",
            arguments: {},
            limits: { runtimeMode: "full-access", interactionMode: "default" },
            success: Result,
          })
          .pipe(Effect.result);
        expect(yield* Ref.get(redirected)).toBe(0);
        expect(result._tag).toBe("Failure");
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
  );

  it.effect("renews a missing peer session once and reuses its replacement", () =>
    Effect.gen(function* () {
      const sessionHeaders: Array<string | undefined> = [];
      const statuses = [200, 202, 404, 200, 202, 200, 200, 200];
      const outcomes: Array<string | null> = [];
      const expiries: Array<string> = [];
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          const index = sessionHeaders.length;
          sessionHeaders.push(request.headers["mcp-session-id"]);
          const status = statuses[index];
          if (status === undefined) throw new Error("Unexpected retry");
          return HttpClientResponse.fromWeb(
            request,
            new Response(
              index === 7
                ? "{}"
                : index >= 5
                  ? JSON.stringify({
                      result: {
                        content: [{ type: "text", text: '{"modes":"approval-required/plan"}' }],
                      },
                    })
                  : "",
              {
                status,
                headers:
                  index === 0
                    ? {
                        "mcp-session-id": "old",
                        [McpInvocationContext.LINK_EXPIRES_AT_HEADER]: "1970-01-02T00:00:00.000Z",
                      }
                    : index === 3
                      ? { "mcp-session-id": "renewed" }
                      : {},
              },
            ),
          );
        }),
      );
      const box = descriptorOf("environment-box", "Box");
      const context = yield* Layer.build(
        PeerMcpClient.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(HttpClient.HttpClient, http),
              Layer.mock(PeerLinks.PeerLinks)({
                resolve: () =>
                  Effect.succeed({
                    link: {
                      environmentId: box.environmentId,
                      launchIdentity: "fixture-link-generation",
                      label: box.label,
                      urls: ["https://peer.example"],
                      access: "auto",
                      linkedAt: DateTime.makeUnsafe(0),
                      expiresAt: DateTime.makeUnsafe(1),
                      lastReachedAt: null,
                      lastError: null,
                    },
                    url: "https://peer.example",
                    token: "fixture",
                    capabilities: box.capabilities,
                  }),
                recordOutcome: (_, outcome) => Effect.sync(() => outcomes.push(outcome.error)),
                recordExpiry: (_, expiresAt) =>
                  Effect.sync(() => expiries.push(DateTime.formatIso(expiresAt))),
              }),
            ),
          ),
        ),
      );
      const client = Context.get(context, PeerMcpClient.PeerMcpClient);
      for (let call = 0; call < 2; call++) {
        expect(
          yield* client.call({
            environmentId: box.environmentId,
            tool: "probe",
            arguments: {},
            limits: { runtimeMode: "approval-required", interactionMode: "plan" },
            success: Result,
          }),
        ).toEqual({ modes: "approval-required/plan" });
      }
      // An answer with neither a result nor an error is the link's problem, not the call's.
      const empty = yield* client
        .call({
          environmentId: box.environmentId,
          tool: "probe",
          arguments: {},
          limits: { runtimeMode: "approval-required", interactionMode: "plan" },
          success: Result,
        })
        .pipe(Effect.flip);
      expect(outcomes).toEqual([null, null, empty.message]);
      // Only the handshake answered with an expiry, and it is kept.
      expect(expiries).toEqual(["1970-01-02T00:00:00.000Z"]);
      expect(sessionHeaders).toEqual([
        undefined,
        "old",
        "old",
        undefined,
        "renewed",
        "renewed",
        "renewed",
        "renewed",
      ]);
    }).pipe(Effect.scoped),
  );

  const here = descriptorOf("environment-here", "Here");
  const peer = EnvironmentId.make("environment-peer");
  const linkedAt = DateTime.makeUnsafe("2026-10-20T00:00:00.000Z");
  const link = {
    environmentId: peer,
    label: "Peer",
    urls: ["https://peer.test"],
    access: "full-access" as const,
    linkedAt,
    expiresAt: DateTime.makeUnsafe("2036-10-20T00:00:00.000Z"),
    lastReachedAt: null,
    lastError: null,
    launchIdentity: "generation",
  };

  // The services the server runtime owns and the client reads optionally.
  const runtime = Layer.mergeAll(
    Layer.succeed(ServerEnvironment.ServerEnvironment, {
      getEnvironmentId: Effect.succeed(here.environmentId),
      getDescriptor: Effect.succeed(here),
    }),
    Layer.mock(Threads.ThreadManagementService)({}),
  );

  it.effect("delegation over the server runtime names this environment to the peer", () =>
    Effect.gen(function* () {
      const requests: Array<string> = [];
      const services = yield* PeerMcpClient.layerOver(runtime).pipe(
        Layer.provide(
          Layer.mock(PeerLinks.PeerLinks)({
            resolve: () =>
              Effect.succeed({
                link,
                url: "https://peer.test",
                token: "token",
                capabilities: here.capabilities,
              }),
            get: () => Effect.succeedSome(link),
            recordOutcome: () => Effect.void,
          }),
        ),
        Layer.provide(
          Layer.succeed(
            HttpClient.HttpClient,
            HttpClient.make((request) => {
              requests.push(request.url);
              return Effect.succeed(
                HttpClientResponse.fromWeb(request, new Response('{"version":1}', { status: 200 })),
              );
            }),
          ),
        ),
        Layer.provide(NodeCrypto.layer),
        Layer.build,
      );
      const peers = Context.get(services, PeerMcpClient.PeerMcpClient);

      // The first call `delegate_task` makes to a linked environment.
      yield* peers.requireTaskLifecycle!(peer, "generation");

      expect(requests).toEqual(["https://peer.test/mcp/peer-control/tasks"]);
      requests.length = 0;
      const refused = yield* peers
        .call({
          environmentId: peer,
          expectedLinkIdentity: "replaced-generation",
          tool: "t3_thread_launch",
          arguments: {},
          limits: { runtimeMode: "full-access", interactionMode: "default" },
          success: Schema.Struct({}),
        })
        .pipe(Effect.flip);
      expect(refused.code).toBe("capability_denied");
      expect(requests).toEqual([]);
    }).pipe(Effect.scoped),
  );

  it.effect.each([true, false])(
    "asks for typed lifecycle outcomes only from a destination that offers them (offered=%s)",
    (offered) =>
      Effect.gen(function* () {
        const posts: Array<string | undefined> = [];
        const services = yield* PeerMcpClient.layerOver(runtime).pipe(
          Layer.provide(
            Layer.mock(PeerLinks.PeerLinks)({
              resolve: () =>
                Effect.succeed({
                  link,
                  url: "https://peer.test",
                  token: "token",
                  capabilities: here.capabilities,
                }),
              get: () => Effect.succeedSome(link),
              recordOutcome: () => Effect.void,
            }),
          ),
          Layer.provide(
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make((request) => {
                if (request.method === "GET")
                  return Effect.succeed(
                    HttpClientResponse.fromWeb(
                      request,
                      new Response(
                        offered ? '{"version":1,"lifecycleOutcomes":1}' : '{"version":1}',
                      ),
                    ),
                  );
                posts.push(request.headers["x-t3-lifecycle-outcomes"]);
                return Effect.succeed(
                  HttpClientResponse.fromWeb(
                    request,
                    new Response('{"type":"pair_gone","reason":"deleted"}'),
                  ),
                );
              }),
            ),
          ),
          Layer.provide(NodeCrypto.layer),
          Layer.build,
        );
        const peers = Context.get(services, PeerMcpClient.PeerMcpClient);
        const observe = () =>
          peers.taskLifecycle!(peer, "generation", {
            pair: {
              parentEnvironmentId: here.environmentId,
              parentThreadId: ThreadId.make("thread:parent"),
              taskId: NodeId.make("node:task"),
              childEnvironmentId: peer,
              childThreadId: ThreadId.make("thread:child"),
              childRunId: null,
            },
            operation: { type: "observe", after: 0, wait: false },
          });
        // The first request learns the format; later ones reuse it.
        expect(yield* observe()).toEqual({ type: "pair_gone", reason: "deleted" });
        yield* observe();
        expect(posts).toEqual(offered ? ["1", "1"] : [undefined, undefined]);
      }).pipe(Effect.scoped),
  );

  it.effect.each(["structured", "legacy", "invalid"] as const)(
    "decodes %s tool replies while keeping presentation text separate",
    (kind) =>
      Effect.scoped(
        Effect.gen(function* () {
          const response = {
            result: {
              content: [
                {
                  type: "text",
                  text: kind !== "structured" ? '{"answer":42}' : "Peer image result.",
                },
              ],
              ...(kind === "legacy"
                ? {}
                : { structuredContent: { answer: kind === "invalid" ? "wrong" : 42 } }),
            },
          };
          const services = yield* PeerMcpClient.layerOver(runtime).pipe(
            Layer.provide(
              Layer.mock(PeerLinks.PeerLinks)({
                resolve: () =>
                  Effect.succeed({
                    link,
                    url: "https://peer.test",
                    token: "token",
                    capabilities: here.capabilities,
                  }),
                recordOutcome: () => Effect.void,
              }),
            ),
            Layer.provide(
              Layer.succeed(
                HttpClient.HttpClient,
                HttpClient.make((request) =>
                  Effect.succeed(
                    HttpClientResponse.fromWeb(
                      request,
                      Response.json(response, { headers: { "mcp-session-id": "fixture-session" } }),
                    ),
                  ),
                ),
              ),
            ),
            Layer.provide(NodeCrypto.layer),
            Layer.build,
          );
          const result = yield* Context.get(services, PeerMcpClient.PeerMcpClient)
            .call({
              environmentId: peer,
              tool: "read_fixture",
              arguments: {},
              limits: { runtimeMode: "full-access", interactionMode: "default" },
              success: replySchema,
            })
            .pipe(Effect.result);
          if (kind === "invalid") expect(result._tag).toBe("Failure");
          else expect(result).toMatchObject({ _tag: "Success", success: { answer: 42 } });
        }),
      ),
  );
  it.effect.each([-32700, -32600, -32601, -32602, -32603, -32000, 12345])(
    "preserves JSON-RPC code %s and only marks protocol refusals final",
    (rpcCode) =>
      Effect.scoped(
        Effect.gen(function* () {
          let posts = 0;
          let dispatchedAt: number | undefined;
          const services = yield* PeerMcpClient.layerOver(runtime).pipe(
            Layer.provide(
              Layer.mock(PeerLinks.PeerLinks)({
                resolve: () =>
                  Effect.succeed({
                    link,
                    url: "https://peer.test",
                    token: "token",
                    capabilities: here.capabilities,
                  }),
                recordOutcome: () => Effect.void,
              }),
            ),
            Layer.provide(
              Layer.succeed(
                HttpClient.HttpClient,
                HttpClient.make((request) =>
                  Effect.sync(() => {
                    posts++;
                    return HttpClientResponse.fromWeb(
                      request,
                      Response.json(
                        { error: { code: rpcCode, message: "Protocol failure" } },
                        { headers: { "mcp-session-id": "fixture-session" } },
                      ),
                    );
                  }),
                ),
              ),
            ),
            Layer.provide(NodeCrypto.layer),
            Layer.build,
          );
          const error = yield* Context.get(services, PeerMcpClient.PeerMcpClient)
            .call({
              environmentId: peer,
              tool: "t3_thread_launch",
              onDispatch: (stage) => {
                if (stage === "sent") dispatchedAt = posts;
              },
              arguments: { clientRequestId: "original-key" },
              limits: { runtimeMode: "full-access", interactionMode: "default" },
              success: replySchema,
            })
            .pipe(Effect.flip);
          const refused = [-32700, -32600, -32601, -32602].includes(rpcCode);
          expect(error.code).toBe(refused ? "invalid_request" : "orchestration_error");
          expect(error.message).toContain(String(rpcCode));
          expect(error).toMatchObject({ rpcCode });
          expect(error.launchReceipt).toBeUndefined();
          expect(posts).toBe(3);
          expect(dispatchedAt).toBe(2);
        }),
      ),
  );
  const replySchema = Schema.Struct({ answer: Schema.Number });
});

it.effect("bounds the session handshake, not a tool call that waits longer", () =>
  Effect.gen(function* () {
    const arrived = yield* Queue.unbounded<number>();
    const answer = yield* Deferred.make<void>();
    let requests = 0;
    const http = HttpClient.make((request) =>
      Effect.gen(function* () {
        const index = requests++;
        yield* Queue.offer(arrived, index);
        // The first initialize, then the next initialized notification, never answer;
        // the third session's tool call answers late.
        if (index === 0 || index === 2) return yield* Effect.never;
        if (index === 5) yield* Deferred.await(answer);
        return HttpClientResponse.fromWeb(
          request,
          new Response(index === 5 ? probeResult : "", {
            status: index === 4 ? 202 : 200,
            headers: { "mcp-session-id": "session" },
          }),
        );
      }),
    );
    const probe = yield* probeThrough(http);

    for (const requestsBeforeStall of [1, 2]) {
      const stalled = yield* probe.pipe(Effect.flip, Effect.forkScoped);
      yield* Queue.takeN(arrived, requestsBeforeStall);
      yield* TestClock.adjust(Duration.seconds(10));
      expect(yield* Fiber.join(stalled)).toMatchObject({
        code: "orchestration_error",
        message: PeerMcpClient.transportFailure.sessionNotStarted.message,
      });
    }

    const waiting = yield* Effect.forkScoped(probe);
    yield* Queue.takeN(arrived, 3);
    yield* TestClock.adjust(Duration.minutes(1));
    yield* Deferred.succeed(answer, undefined);
    expect(yield* Fiber.join(waiting)).toEqual({ modes: "approval-required/plan" });
  }).pipe(Effect.scoped, Effect.provide(NodeCrypto.layer)),
);

/** Answers each request in order with a status, or drops the connection for "drop". */
const answering = (answers: ReadonlyArray<number | "drop">) => {
  let requests = 0;
  return HttpClient.make((request) => {
    const answer = answers[requests++];
    if (answer === undefined) return Effect.die("Unexpected retry");
    return answer === "drop"
      ? Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request, cause: "ECONNRESET" }),
          }),
        )
      : Effect.succeed(
          HttpClientResponse.fromWeb(
            request,
            new Response("", { status: answer, headers: { "mcp-session-id": "session" } }),
          ),
        );
  });
};

it.effect.each([
  {
    name: "a session that never starts",
    answers: ["drop"],
    says: [/did not start a session/, /The call did not run there/, /Retry once/],
  },
  {
    name: "a gateway error before the session starts",
    answers: [502],
    says: [/answered HTTP 502 instead of T3 Code/, /The call did not run there/, /Retry once/],
  },
  {
    name: "a reply lost after the tool request left",
    answers: [200, 202, "drop"],
    says: [/dropped before its reply arrived/, /may still have run there/, /Retry a read once/],
  },
  {
    name: "a tunnel timeout on the tool request",
    answers: [200, 202, 524],
    says: [/answered HTTP 524 instead of T3 Code/, /may still have run there/, /Retry a read once/],
  },
] as const)("tells the agent what failed and whether to retry: $name", (failure) =>
  Effect.gen(function* () {
    const outcomes: Array<string | null> = [];
    const probe = yield* probeThrough(answering(failure.answers), {
      recordOutcome: (_environmentId, outcome) => Effect.sync(() => outcomes.push(outcome.error)),
    });
    const failed = yield* Effect.flip(probe);
    // Still the code RemoteDelegation follows again, unlike a revoked or expired link.
    expect(failed.code).toBe("orchestration_error");
    for (const said of failure.says) expect(failed.message).toMatch(said);
    // A lost transport says nothing lasting about the link, so the listing stays clean.
    expect(outcomes).toEqual([]);
  }).pipe(Effect.provide(NodeCrypto.layer)),
);

it.effect(
  "strips inbound remote firstObservedAt before decoding lifecycle observations so invalid or spoofed remote timestamps never reject or poison requests",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const box = descriptorOf("environment-box", "Box");
        const observationPayload = JSON.stringify({
          type: "observation",
          observation: {
            cursor: 1,
            snapshot: {
              sequence: 1,
              observedAt: "2026-09-04T12:01:00.000Z",
              title: "Remote worker",
              workState: "working",
              pendingChildren: 0,
              queuedRuns: 0,
              recoveryWaiting: false,
              incomplete: false,
              executionSettled: false,
              pendingQuestions: 0,
              requestCount: 2,
              requests: [
                {
                  environmentId: "environment-box",
                  threadId: "thread-remote",
                  requestId: "req-numeric-first-observed",
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: 17,
                },
                {
                  environmentId: "environment-box",
                  threadId: "thread-remote",
                  requestId: "req-spoofed-first-observed",
                  revision: 1,
                  kind: "command",
                  responseType: "live",
                  firstObservedAt: "2000-01-01T00:00:00.000Z",
                },
              ],
            },
          },
        });
        const http = HttpClient.make((request) =>
          Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              new Response(
                request.url.includes("capabilities")
                  ? JSON.stringify({ lifecycleVersion: 1, lifecycleOutcomes: 1 })
                  : observationPayload,
                { status: 200, headers: { "content-type": "application/json" } },
              ),
            ),
          ),
        );
        const link = {
          environmentId: box.environmentId,
          label: box.label,
          urls: ["https://peer.example"],
          access: "auto" as const,
          linkedAt: DateTime.makeUnsafe(0),
          expiresAt: DateTime.makeUnsafe(1),
          lastReachedAt: null,
          lastError: null,
          launchIdentity: "fixture",
        };
        const context = yield* Layer.build(
          PeerMcpClient.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(HttpClient.HttpClient, http),
                layerHere,
                Layer.mock(PeerLinks.PeerLinks)({
                  get: () => Effect.succeedSome(link),
                  resolve: () =>
                    Effect.succeed({
                      link,
                      url: "https://peer.example",
                      token: "fixture",
                      capabilities: box.capabilities,
                    }),
                  recordOutcome: () => Effect.void,
                }),
              ),
            ),
          ),
        );
        const client = Context.get(context, PeerMcpClient.PeerMcpClient);
        const result = yield* client.taskLifecycle!(box.environmentId, "fixture", {
          pair: {
            parentEnvironmentId: EnvironmentId.make("environment-a"),
            parentThreadId: ThreadId.make("thread-parent"),
            taskId: NodeId.make("task-1"),
            childEnvironmentId: box.environmentId,
            childThreadId: ThreadId.make("thread-remote"),
            childRunId: null,
          },
          operation: { type: "observe", after: 0, afterSnapshot: 0, wait: false },
        });
        expect(result.type).toBe("observation");
        if (result.type !== "observation") return;
        expect(result.observation.snapshot.requests.map((r) => r.requestId)).toEqual([
          "req-numeric-first-observed",
          "req-spoofed-first-observed",
        ]);
        expect(result.observation.snapshot.requests.map((r) => r.firstObservedAt)).toEqual([
          undefined,
          undefined,
        ]);

        const parentNow = "2026-09-04T12:05:00.000Z";
        const merged = mergeRemoteSnapshotFirstObservedAt(
          undefined,
          result.observation.snapshot,
          parentNow,
        );
        expect(merged.requests.map((r) => r.firstObservedAt)).toEqual([parentNow, parentNow]);
      }),
    ).pipe(Effect.provide(NodeCrypto.layer)),
);
