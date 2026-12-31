import { layerLoopbackServerTest } from "../testUtils/loopbackHttpServer.ts";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as BridgeLinkedThread from "./bridgeLinkedThread.ts";

const local = "local-env";
const linked = "bestia-env";

it.effect("an environment session reads and messages only a stored link", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const calls: Array<{ readonly tool: string; readonly arguments: Record<string, unknown> }> =
        [];
      const bound = new Map<string, string>();
      const state: { disabled?: string } = {};
      const services = yield* Layer.build(
        HttpRouter.serve(BridgeLinkedThread.layer, { disableListenLog: true }).pipe(
          Layer.provideMerge(
            Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
              authenticateHttpRequest: (request: HttpServerRequest.HttpServerRequest) => {
                const token = request.headers.authorization;
                const session =
                  token === "Bearer read"
                    ? { scopes: ["orchestration:read"], sessionId: "session-read" }
                    : token === "Bearer both"
                      ? {
                          scopes: ["orchestration:read", "orchestration:operate"],
                          sessionId: "session-bridge",
                        }
                      : token === "Bearer other"
                        ? {
                            scopes: ["orchestration:read", "orchestration:operate"],
                            sessionId: "session-other",
                          }
                        : undefined;
                return session === undefined
                  ? Effect.fail(new EnvironmentAuth.ServerAuthMissingCredentialError())
                  : Effect.succeed(session as unknown as EnvironmentAuth.AuthenticatedSession);
              },
            } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(PeerLinks.PeerLinks, {
              get disabled() {
                return state.disabled;
              },
              get: (environmentId: EnvironmentId) =>
                Effect.succeed(environmentId === linked ? Option.some({} as never) : Option.none()),
            } as unknown as PeerLinks.PeerLinks["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(PeerMcpClient.PeerMcpClient, {
              call: (input: {
                readonly tool: string;
                readonly arguments: Record<string, unknown>;
              }) => {
                calls.push({ tool: input.tool, arguments: input.arguments });
                const threadId = input.arguments.threadId as ThreadId;
                if (input.tool === "t3_thread_send") {
                  const key = String(input.arguments.clientRequestId);
                  const message = String(input.arguments.message);
                  const prior = bound.get(key);
                  if (prior !== undefined && prior !== message) {
                    return Effect.fail(
                      new OrchestratorMcpFailure({
                        code: "invalid_request",
                        message: "The request key was already bound to different input.",
                      }),
                    );
                  }
                  bound.set(key, message);
                }
                if (input.tool === "t3_thread_read") {
                  if (threadId === "missing") {
                    return Effect.fail(
                      new OrchestratorMcpFailure({ code: "thread_not_found", message: "missing" }),
                    );
                  }
                  if (threadId === "archived") {
                    return Effect.succeed({ thread: { threadId, archived: true } });
                  }
                  if (threadId === "readonly") {
                    return Effect.succeed({
                      thread: { threadId, archived: false, readOnly: true as const },
                    });
                  }
                  return Effect.succeed({ thread: { threadId, archived: false } });
                }
                return Effect.succeed({
                  threadId,
                  messageId: "message-1",
                  delivery: "started",
                });
              },
            } as unknown as PeerMcpClient.PeerMcpClient["Service"]),
          ),
          Layer.provideMerge(
            Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
              getEnvironmentId: Effect.succeed(EnvironmentId.make(local)),
            }),
          ),
          Layer.provideMerge(layerLoopbackServerTest),
        ),
      );
      const client = Context.get(services, HttpClient.HttpClient);
      const request = (method: "GET" | "POST", path: string, token?: string, body?: unknown) =>
        Effect.gen(function* () {
          const response = yield* client.execute(
            HttpClientRequest.make(method)(path).pipe(
              token === undefined
                ? (init) => init
                : HttpClientRequest.setHeader("authorization", token),
              body === undefined
                ? (init) => init
                : HttpClientRequest.bodyText(JSON.stringify(body), "application/json"),
            ),
          );
          return { status: response.status, payload: JSON.parse(yield* response.text) };
        }).pipe(Effect.orDie);

      const open = yield* request("GET", `/api/orchestration/linked-threads/${linked}/thread-a`);
      assert.deepEqual(open, { status: 401, payload: { reason: "unauthorized" } });

      const here = yield* request(
        "GET",
        `/api/orchestration/linked-threads/${local}/thread-a`,
        "Bearer read",
      );
      assert.deepEqual(here, { status: 400, payload: { reason: "local_environment" } });

      const unknown = yield* request(
        "GET",
        "/api/orchestration/linked-threads/other-env/thread-a",
        "Bearer read",
      );
      assert.deepEqual(unknown, { status: 404, payload: { reason: "environment_not_linked" } });

      const missing = yield* request(
        "GET",
        `/api/orchestration/linked-threads/${linked}/missing`,
        "Bearer read",
      );
      assert.deepEqual(missing, { status: 404, payload: { reason: "thread_not_found" } });

      const archived = yield* request(
        "GET",
        `/api/orchestration/linked-threads/${linked}/archived`,
        "Bearer read",
      );
      assert.deepEqual(archived, { status: 409, payload: { reason: "thread_archived" } });

      const readonly = yield* request(
        "GET",
        `/api/orchestration/linked-threads/${linked}/readonly`,
        "Bearer both",
      );
      assert.deepEqual(readonly, { status: 409, payload: { reason: "thread_read_only" } });
      assert.deepEqual(
        calls.map((call) => call.tool),
        ["t3_thread_read", "t3_thread_read", "t3_thread_read"],
      );

      const found = yield* request(
        "GET",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer read",
      );
      assert.deepEqual(found, {
        status: 200,
        payload: { threadId: "thread-a", archived: false, readOnly: false },
      });

      const refused = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer read",
        { text: "hello", clientRequestId: "req-1" },
      );
      assert.deepEqual(refused, { status: 403, payload: { reason: "scope_required" } });
      assert.equal(
        calls.some((call) => call.tool === "t3_thread_send"),
        false,
      );

      const sent = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer both",
        { text: "hello", clientRequestId: "req-1" },
      );
      assert.deepEqual(sent, {
        status: 200,
        payload: { threadId: "thread-a", messageId: "message-1", delivery: "started" },
      });
      const send = calls.find((call) => call.tool === "t3_thread_send");
      const firstId = send?.arguments.clientRequestId;
      assert.equal(send?.arguments.threadId, "thread-a");
      assert.equal(send?.arguments.message, "hello");
      assert.equal(send?.arguments.mode, "auto");
      assert.equal(send?.arguments.environmentId, undefined);
      assert.notEqual(firstId, "req-1");
      assert.match(String(firstId), /^[0-9a-f]{64}$/);

      const other = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer other",
        { text: "from the other session", clientRequestId: "req-1" },
      );
      assert.deepEqual(other, {
        status: 200,
        payload: { threadId: "thread-a", messageId: "message-1", delivery: "started" },
      });
      const sentIds = calls
        .filter((call) => call.tool === "t3_thread_send")
        .map((call) => call.arguments.clientRequestId);
      assert.equal(sentIds.length, 2);
      assert.notEqual(sentIds[1], firstId);

      const retry = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer both",
        { text: "hello", clientRequestId: "req-1" },
      );
      assert.equal(retry.status, 200);
      assert.equal(
        calls.filter((call) => call.tool === "t3_thread_send").at(-1)?.arguments.clientRequestId,
        firstId,
      );

      const clash = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer both",
        { text: "changed", clientRequestId: "req-1" },
      );
      assert.deepEqual(clash, { status: 502, payload: { reason: "peer_failed" } });
      assert.equal(
        calls.filter((call) => call.tool === "t3_thread_send").at(-1)?.arguments.clientRequestId,
        firstId,
      );

      const beforeInvalid = calls.length;
      const tooLong = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer both",
        { text: "hello", clientRequestId: "x".repeat(257) },
      );
      assert.deepEqual(tooLong, { status: 400, payload: { reason: "invalid_body" } });
      assert.equal(calls.length, beforeInvalid);
      assert.equal(calls.filter((call) => call.tool === "t3_thread_send").length, 4);

      state.disabled = "off";
      calls.length = 0;
      const off = yield* request(
        "POST",
        `/api/orchestration/linked-threads/${linked}/thread-a`,
        "Bearer both",
        { text: "hello", clientRequestId: "req-1" },
      );
      assert.deepEqual(off, { status: 403, payload: { reason: "links_disabled" } });
      assert.deepEqual(calls, []);
    }),
  ),
);
