/**
 * HTTP transport for ContextMD serving: `moment` answers a hook event with the bytes to print (200)
 * or nothing (204), `settle/<delivery>` confirms the reply was written, `release/<delivery>` frees a
 * dropped one. Hooks authenticate with an environment session holding `orchestration:read`.
 */
import * as ByteSize from "effect/ByteSize";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ContextmdServing from "./ContextmdServing.ts";

const PREFIX = "/contextmd/v1";
const AUTH_CACHE_TTL_MS = 30_000;
const AUTH_CACHE_MAX_ENTRIES = 512;

export const layer = HttpRouter.use((router) =>
  Effect.gen(function* () {
    const serving = yield* ContextmdServing.ContextmdServing;
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    const sessions = yield* Effect.serviceOption(SessionStore.SessionStore);
    const clock = yield* Clock.Clock;
    const authCache = new Map<
      string,
      {
        readonly allowed: boolean;
        readonly sessionId: string;
        readonly expiresAtMs: number;
      }
    >();
    if (Option.isSome(sessions)) {
      yield* sessions.value.streamChanges.pipe(
        Stream.runForEach((change) =>
          Effect.sync(() => {
            if (change.type !== "clientRemoved") return;
            for (const [key, entry] of authCache) {
              if (entry.sessionId === change.sessionId) authCache.delete(key);
            }
          }),
        ),
        Effect.ignoreCause,
        Effect.forkScoped,
      );
    }
    const authorized = Effect.fnUntraced(
      function* (request: HttpServerRequest.HttpServerRequest) {
        const cacheKey = Option.isSome(sessions)
          ? (request.headers["authorization"] ?? request.headers["cookie"] ?? "")
          : "";
        const nowMs = clock.currentTimeMillisUnsafe();
        if (cacheKey !== "") {
          const hit = authCache.get(cacheKey);
          if (hit !== undefined && nowMs < hit.expiresAtMs) return hit.allowed;
          if (hit !== undefined) authCache.delete(cacheKey);
        }
        const session = yield* auth.authenticateHttpRequest(request).pipe(
          // Receipt hooks have only 300 ms after printing. Their auth lookup must not queue on writers.
          NodeSqliteClient.readOnly,
        );
        const allowed = session.scopes.includes("orchestration:read");
        if (cacheKey !== "") {
          if (authCache.size >= AUTH_CACHE_MAX_ENTRIES) {
            const oldest = authCache.keys().next().value;
            if (oldest !== undefined) authCache.delete(oldest);
          }
          const sessionExpiry =
            session.expiresAt === undefined
              ? nowMs + AUTH_CACHE_TTL_MS
              : DateTime.toEpochMillis(session.expiresAt);
          authCache.set(cacheKey, {
            allowed,
            sessionId: session.sessionId,
            expiresAtMs: Math.min(nowMs + AUTH_CACHE_TTL_MS, sessionExpiry),
          });
        }
        return allowed;
      },
      Effect.orElseSucceed(() => false),
    );
    const unauthorized = (request: HttpServerRequest.HttpServerRequest) =>
      serving
        .rejected({
          harness: request.headers["x-contextmd-harness"],
          delivery: request.headers["x-contextmd-delivery"],
        })
        .pipe(Effect.as(HttpServerResponse.empty({ status: 401 })));

    yield* router.add(
      "POST",
      `${PREFIX}/moment`,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const length = request.headers["content-length"];
        const reply = yield* serving.moment({
          authorized: authorized(request),
          harness: request.headers["x-contextmd-harness"],
          delivery: request.headers["x-contextmd-delivery"],
          contentLength: length === undefined ? undefined : Number(length),
          pointerDelivery: request.headers["x-contextmd-pointer-delivery"],
          // Chunked requests carry no content-length, so the reader itself is capped.
          body: request.text.pipe(
            Effect.provideService(
              HttpIncomingMessage.MaxBodySize,
              ByteSize.bytes(ContextmdServing.MAX_BODY_BYTES),
            ),
            Effect.orElseSucceed(() => null),
          ),
        });
        return reply.status === 200
          ? HttpServerResponse.text(reply.body, { status: 200, contentType: "application/json" })
          : HttpServerResponse.empty({ status: reply.status });
      }).pipe(Effect.withTracerEnabled(false)),
    );
    yield* router.add(
      "POST",
      `${PREFIX}/settle/*`,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (!(yield* authorized(request))) return yield* unauthorized(request);
        const url = HttpServerRequest.toURL(request);
        if (Option.isNone(url)) return HttpServerResponse.empty({ status: 400 });
        const reply = yield* serving.settle(url.value.pathname.slice(`${PREFIX}/settle/`.length));
        return HttpServerResponse.empty({ status: reply.status });
      }).pipe(Effect.withTracerEnabled(false)),
    );
    yield* router.add(
      "POST",
      `${PREFIX}/release/*`,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (!(yield* authorized(request))) return yield* unauthorized(request);
        const url = HttpServerRequest.toURL(request);
        if (Option.isNone(url)) return HttpServerResponse.empty({ status: 400 });
        const reply = yield* serving.release(url.value.pathname.slice(`${PREFIX}/release/`.length));
        return HttpServerResponse.empty({ status: reply.status });
      }).pipe(Effect.withTracerEnabled(false)),
    );
    for (const action of ["applying", "settle", "release"] as const) {
      yield* router.add(
        "POST",
        `${PREFIX}/pointer/${action}/*`,
        Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          if (!(yield* authorized(request))) return yield* unauthorized(request);
          const url = HttpServerRequest.toURL(request);
          if (Option.isNone(url)) return HttpServerResponse.empty({ status: 400 });
          const delivery = url.value.pathname.slice(`${PREFIX}/pointer/${action}/`.length);
          const reply = yield* action === "applying"
            ? serving.pointerApplying(delivery)
            : action === "settle"
              ? serving.pointerSettle(delivery)
              : serving.pointerRelease(
                  delivery,
                  url.value.searchParams.get("reason") ?? "client_release",
                );
          return HttpServerResponse.empty({ status: reply.status });
        }).pipe(
          Effect.withTracerEnabled(false),
          Effect.catchTags({
            ContextmdPointerDeliveryError: () =>
              Effect.succeed(HttpServerResponse.empty({ status: 500 })),
          }),
        ),
      );
    }
  }),
);
