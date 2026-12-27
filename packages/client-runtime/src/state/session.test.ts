import { describe, expect, it } from "@effect/vitest";
import type { AuthSessionState } from "@t3tools/contracts/auth";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { EnvironmentAuthInvalidError } from "@t3tools/contracts/environmentHttp";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";

import {
  AVAILABLE_CONNECTION_STATE,
  ConnectionBlockedError,
  PrimaryConnectionTarget,
  type PreparedConnection,
} from "../connection/model.ts";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import * as RpcHttp from "../rpc/http.ts";
import type { RpcSession } from "../rpc/session.ts";
import { createEnvironmentSessionAtoms, sessionDeniesScope } from "./session.ts";

const TARGET = new PrimaryConnectionTarget({
  environmentId: EnvironmentId.make("environment-1"),
  label: "Test environment",
  httpBaseUrl: "https://environment.example.test",
  wsBaseUrl: "wss://environment.example.test",
});
const PREPARED: PreparedConnection = {
  environmentId: TARGET.environmentId,
  label: TARGET.label,
  httpBaseUrl: "https://environment.example.test",
  socketUrl: "wss://environment.example.test/ws",
  httpAuthorization: { _tag: "Bearer", token: "bearer-token" },
  target: TARGET,
};
const SESSION = {
  authenticated: true,
  auth: {
    policy: "remote-reachable",
    bootstrapMethods: [],
    sessionMethods: [],
    sessionCookieName: "t3_session",
  },
  scopes: ["orchestration:read"],
} satisfies AuthSessionState;

const rpcSession = (): RpcSession => ({ closed: Effect.never }) as unknown as RpcSession;

const makeHarness = Effect.fn("TestSessionState.makeHarness")(function* (
  reply: (requestNumber: number) => Promise<Response>,
) {
  let requestCount = 0;
  const originChecks = yield* Ref.make(0);
  const state = yield* SubscriptionRef.make(AVAILABLE_CONNECTION_STATE);
  const transport = yield* SubscriptionRef.make(Option.some(rpcSession()));
  const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
    target: TARGET,
    state,
    session: transport,
    prepared: yield* SubscriptionRef.make(Option.some(PREPARED)),
    connect: Effect.void,
    disconnect: Effect.void,
    retryNow: Effect.void,
    checkHttpOrigin: Ref.update(originChecks, (count) => count + 1),
  } satisfies EnvironmentSupervisor.EnvironmentSupervisor["Service"]);
  const followStream: EnvironmentRegistry.EnvironmentRegistry["Service"]["followStream"] = (
    _environmentId,
    stream,
  ) => Stream.provideService(stream, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
  const run: EnvironmentRegistry.EnvironmentRegistry["Service"]["run"] = (_environmentId, effect) =>
    Effect.provideService(effect, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
  const runtime = Atom.runtime(
    Layer.mergeAll(
      Layer.succeed(
        EnvironmentRegistry.EnvironmentRegistry,
        EnvironmentRegistry.EnvironmentRegistry.of({
          followStream,
          run,
        } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"]),
      ),
      RpcHttp.layerRemoteHttpClient(async () => reply(++requestCount)),
      // The test's clock, so the retry wait moves with `TestClock.adjust`.
      Layer.succeed(Clock.Clock, yield* Clock.Clock),
    ),
  );
  const registry = yield* Effect.acquireRelease(Effect.sync(AtomRegistry.make), (registry) =>
    Effect.sync(() => registry.dispose()),
  );
  const results = yield* Queue.unbounded<AsyncResult.AsyncResult<AuthSessionState, unknown>>();
  const atom = createEnvironmentSessionAtoms(runtime).sessionStateAtom(TARGET.environmentId);
  const unsubscribe = registry.subscribe(atom, (result) => Queue.offerUnsafe(results, result), {
    immediate: true,
  });
  yield* Effect.addFinalizer(() => Effect.sync(unsubscribe));
  const nextSettled = Effect.fn("TestSessionState.nextSettled")(function* () {
    for (;;) {
      const result = yield* Queue.take(results);
      if (!result.waiting && result._tag !== "Initial") return result;
    }
  });
  return {
    state,
    transport,
    originChecks,
    nextSettled,
    current: () => registry.get(atom),
  };
});

const unreachable = () => Promise.reject(new TypeError("Network request failed"));

describe("environment session state", () => {
  it.effect("fetches permissions again when the connection is re-established", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness((requestNumber) =>
        requestNumber === 1 ? unreachable() : Promise.resolve(Response.json(SESSION)),
      );
      expect((yield* harness.nextSettled())._tag).toBe("Failure");

      yield* SubscriptionRef.set(harness.transport, Option.some(rpcSession()));

      expect(yield* harness.nextSettled()).toMatchObject({ _tag: "Success", value: SESSION });
    }),
  );

  it.effect("retries a failed permission check with backoff that restarts per connection", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness((requestNumber) =>
        requestNumber <= 3 ? unreachable() : Promise.resolve(Response.json(SESSION)),
      );
      expect((yield* harness.nextSettled())._tag).toBe("Failure");

      yield* TestClock.adjust("2 seconds");
      expect((yield* harness.nextSettled())._tag).toBe("Failure");

      yield* SubscriptionRef.set(harness.transport, Option.some(rpcSession()));
      expect((yield* harness.nextSettled())._tag).toBe("Failure");

      yield* TestClock.adjust("2 seconds");
      expect(yield* harness.nextSettled()).toMatchObject({ _tag: "Success", value: SESSION });
    }),
  );

  // "Cannot control" must reflect the host's answer, not a lookup still pending or lost on the network.
  it.effect("denies a scope only once the host has answered without it", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness((requestNumber) => {
        if (requestNumber === 1) return Promise.resolve(Response.json(SESSION));
        if (requestNumber === 2) return unreachable();
        return Promise.resolve(new Response(null, { status: 401 }));
      });
      expect(sessionDeniesScope(AsyncResult.initial(), "orchestration:read")).toBe(false);

      const answered = yield* harness.nextSettled();
      expect(sessionDeniesScope(answered, "orchestration:read")).toBe(false);
      expect(sessionDeniesScope(answered, "orchestration:operate")).toBe(true);
      expect(yield* Ref.get(harness.originChecks)).toBe(0);

      yield* SubscriptionRef.set(harness.transport, Option.some(rpcSession()));
      const networkFailure = yield* harness.nextSettled();
      expect(networkFailure._tag).toBe("Failure");
      expect(sessionDeniesScope(networkFailure, "orchestration:operate")).toBe(false);
      expect(yield* Ref.get(harness.originChecks)).toBe(1);

      yield* SubscriptionRef.set(harness.transport, Option.some(rpcSession()));
      expect(sessionDeniesScope(yield* harness.nextSettled(), "orchestration:read")).toBe(true);
      expect(yield* Ref.get(harness.originChecks)).toBe(1);

      // Wrapped DPoP credential renewal failures distinguish host refusals from clock skew.
      const hostRefusal: AsyncResult.AsyncResult<AuthSessionState, unknown> = AsyncResult.failure(
        Cause.fail(
          new RpcHttp.RemoteEnvironmentAuthFetchError({
            message: "Could not authorize the environment request.",
            cause: new ConnectionBlockedError({
              reason: "authentication",
              hop: "server",
              detail: "Credential revoked",
            }),
          }),
        ),
      );
      expect(sessionDeniesScope(hostRefusal, "orchestration:operate")).toBe(true);

      const clockSkew: AsyncResult.AsyncResult<AuthSessionState, unknown> = AsyncResult.failure(
        Cause.fail(
          new RpcHttp.RemoteEnvironmentAuthFetchError({
            message: "Could not authorize the environment request.",
            cause: new ConnectionBlockedError({
              reason: "authentication",
              hop: "server",
              failureCause: "clock_skew",
              detail: "Clock skew",
            }),
          }),
        ),
      );
      expect(sessionDeniesScope(clockSkew, "orchestration:operate")).toBe(false);

      // Direct EnvironmentAuthInvalidError (e.g. after DPoP HTTP retry) also distinguishes clock skew.
      const dpopClockSkew: AsyncResult.AsyncResult<AuthSessionState, unknown> = AsyncResult.failure(
        Cause.fail(
          new EnvironmentAuthInvalidError({
            code: "auth_invalid",
            reason: "invalid_credential",
            dpopFailureReason: "time_window",
            traceId: "trace-skew",
          }),
        ),
      );
      expect(sessionDeniesScope(dpopClockSkew, "orchestration:operate")).toBe(false);

      const dpopInvalidCredential: AsyncResult.AsyncResult<AuthSessionState, unknown> =
        AsyncResult.failure(
          Cause.fail(
            new EnvironmentAuthInvalidError({
              code: "auth_invalid",
              reason: "invalid_credential",
              traceId: "trace-invalid",
            }),
          ),
        );
      expect(sessionDeniesScope(dpopInvalidCredential, "orchestration:operate")).toBe(true);

      const bareHostRefusal: AsyncResult.AsyncResult<AuthSessionState, unknown> =
        AsyncResult.failure(
          Cause.fail(
            new ConnectionBlockedError({
              reason: "authentication",
              hop: "server",
              detail: "Credential revoked",
            }),
          ),
        );
      expect(sessionDeniesScope(bareHostRefusal, "orchestration:operate")).toBe(true);
    }),
  );

  it.effect(
    "denies scopes when reconnect blocks on a host credential refusal without a live transport",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness(() => Promise.resolve(Response.json(SESSION)));
        const initial = yield* harness.nextSettled();
        expect(sessionDeniesScope(initial, "orchestration:read")).toBe(false);

        // Dropping the transport and blocking on clock skew must not deny the scope.
        yield* SubscriptionRef.set(harness.transport, Option.none());
        yield* SubscriptionRef.set(harness.state, {
          ...AVAILABLE_CONNECTION_STATE,
          phase: "blocked",
          lastFailure: new ConnectionBlockedError({
            reason: "authentication",
            hop: "server",
            failureCause: "clock_skew",
            detail: "Clock skew",
          }),
        });
        expect(sessionDeniesScope(harness.current(), "orchestration:read")).toBe(false);

        // Blocking on a host credential refusal must deny scopes immediately even without a transport.
        yield* SubscriptionRef.set(harness.state, {
          ...AVAILABLE_CONNECTION_STATE,
          phase: "blocked",
          lastFailure: new ConnectionBlockedError({
            reason: "authentication",
            hop: "server",
            detail: "Credential revoked",
          }),
        });
        const refused = yield* harness.nextSettled();
        expect(refused._tag).toBe("Failure");
        expect(sessionDeniesScope(refused, "orchestration:read")).toBe(true);

        // Reconnecting with a valid credential clears the denial and re-fetches session scopes.
        yield* SubscriptionRef.set(harness.state, AVAILABLE_CONNECTION_STATE);
        yield* SubscriptionRef.set(harness.transport, Option.some(rpcSession()));
        const recovered = yield* harness.nextSettled();
        expect(recovered).toMatchObject({ _tag: "Success", value: SESSION });
        expect(sessionDeniesScope(recovered, "orchestration:read")).toBe(false);
      }),
  );
});
