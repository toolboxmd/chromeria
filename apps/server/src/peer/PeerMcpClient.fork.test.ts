import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, NodeId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { mergeRemoteSnapshotFirstObservedAt } from "@t3tools/contracts/peerTask";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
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

const refusal = new OrchestratorMcpFailure({
  code: "thread_not_found",
  message: "Thread thread-gone was not found.",
});

const decodeProbeRequest = Schema.decodeUnknownEffect(
  Schema.Struct({
    params: Schema.optional(Schema.Struct({ name: Schema.optional(Schema.String) })),
  }),
);

it.layer(NodeCrypto.layer)("peer MCP client", (it) => {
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

  const here = descriptorOf("environment-here", "Here");
  it.effect("binds plain request metadata to the linked OAuth call and its mode limit", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const received = yield* Ref.make<McpInvocationContext.McpInvocationScope | undefined>(
          undefined,
        );
        const handlers = McpToolAccess.toLayer(toolkit, {
          probe: McpToolAccess.reads(() =>
            Effect.gen(function* () {
              const scope = yield* McpInvocationContext.McpInvocationContext;
              yield* Ref.set(received, scope);
              const modes = McpInvocationContext.clientModeCeiling(scope.client);
              return { modes: `${modes.runtimeMode}/${modes.interactionMode}` };
            }),
          ),
          hold: McpToolAccess.reads(() => Effect.succeed({ modes: "" })),
          refuse: McpToolAccess.reads(() => Effect.fail(refusal)),
        });
        const box = descriptorOf("environment-box", "Box");
        const destination = yield* servePeer(
          box,
          McpHttpServer.toolkitRegistration(toolkit, handlers),
        );
        const context = yield* Layer.build(layerLinkingEnvironment(here));
        const links = Context.get(context, PeerLinks.PeerLinks);
        yield* linkTo(links, destination);
        const { link, token } = yield* links.resolve(box.environmentId);
        const owner = { namespace: "thread:source", generation: `source:${link.launchIdentity}` };
        const secretOrigin = {
          ...owner,
          threadId: ThreadId.make("source"),
          runId: RunId.make("run"),
        };
        const taskId = NodeId.make("task");
        const client = Context.get(context, PeerMcpClient.PeerMcpClient);
        const call = (generation: string) =>
          client.call({
            environmentId: box.environmentId,
            sourceEnvironmentId: here.environmentId,
            tool: "probe",
            arguments: {},
            requestOwner: { ...owner, generation },
            taskId,
            secretOrigin,
            limits: { runtimeMode: "approval-required", interactionMode: "plan" },
            success: Result,
          });
        expect(yield* call(owner.generation)).toEqual({ modes: "approval-required/plan" });
        expect(yield* Ref.get(received)).toMatchObject({
          client: { linked: true },
          peer: {
            environmentId: here.environmentId,
            generation: link.launchIdentity,
            credentialIdentity: Hex.encode(sha256(new TextEncoder().encode(token))),
          },
          requestOwner: owner,
          requestNamespace: owner.namespace,
          taskId,
          secretOrigin,
        });
        yield* Ref.set(received, undefined);
        expect((yield* call("source:retired").pipe(Effect.flip)).code).toBe("capability_denied");
        expect(yield* Ref.get(received)).toBeUndefined();
      }),
    ).pipe(Effect.provide(layerLoopbackServerTest)),
  );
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
              expect(JSON.parse(request.headers["t3-peer-link"] ?? "null")).toEqual({
                environmentId: here.environmentId,
                generation: link.launchIdentity,
              });
              expect(request.headers["t3-peer-authority"]).toBeUndefined();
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
