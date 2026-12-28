import type { AuthAccessSnapshot, AuthAccessStreamSnapshotEvent } from "@t3tools/contracts/auth";
import { AuthSessionId, EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Effect from "effect/Effect";
import * as Cause from "effect/Cause";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Stream from "effect/Stream";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { EnvironmentRegistry } from "../connection/registry.ts";
import { EnvironmentSupervisor } from "../connection/supervisor.ts";
import {
  type PreparedConnection,
  AVAILABLE_CONNECTION_STATE,
  BearerConnectionTarget,
} from "../connection/model.ts";
import type { RpcSession } from "../rpc/session.ts";
import { createdPairingLinkEnded } from "../environmentAccess.ts";
import {
  applyAuthAccessStreamEvent,
  EMPTY_AUTH_ACCESS_SNAPSHOT,
  rereadAuthAccess,
  createAuthEnvironmentAtoms,
} from "./auth.ts";

describe("applyAuthAccessStreamEvent", () => {
  it("accumulates rapid pairing-link and client updates into one snapshot", () => {
    const pairingLink = {
      id: "pairing-link",
      scopes: ["orchestration:read"],
      subject: "subject",
      label: "Phone",
      createdAt: DateTime.makeUnsafe("2036-04-07T00:00:00.000Z"),
      expiresAt: DateTime.makeUnsafe("2036-04-07T00:05:00.000Z"),
    } as const;
    const clientSession = {
      sessionId: AuthSessionId.make("session-client"),
      subject: "subject",
      scopes: ["orchestration:read"],
      method: "browser-session-cookie",
      client: {
        label: "Phone",
        deviceType: "mobile",
      },
      issuedAt: DateTime.makeUnsafe("2036-04-07T00:00:00.000Z"),
      expiresAt: DateTime.makeUnsafe("2036-05-07T00:00:00.000Z"),
      lastConnectedAt: null,
      connected: true,
      current: false,
    } as const;

    const withPairingLink = applyAuthAccessStreamEvent(EMPTY_AUTH_ACCESS_SNAPSHOT, {
      version: 1,
      revision: 1,
      type: "pairingLinkUpserted",
      payload: pairingLink,
    });
    const withClient = applyAuthAccessStreamEvent(withPairingLink, {
      version: 1,
      revision: 2,
      type: "clientUpserted",
      payload: clientSession,
    });

    expect(withClient).toEqual({
      pairingLinks: [pairingLink],
      clientSessions: [clientSession],
    });
  });
});

describe("rereadAuthAccess", () => {
  it.effect("ends a link that was gone before any snapshot listed it, and not before", () =>
    Effect.gen(function* () {
      const answers = yield* Queue.unbounded<AuthAccessStreamSnapshotEvent>();
      const empty = (): AuthAccessStreamSnapshotEvent => ({
        version: 1,
        revision: 1,
        type: "snapshot",
        payload: { ...EMPTY_AUTH_ACCESS_SNAPSHOT },
      });
      const registry = AtomRegistry.make();
      yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()));
      const atom = Atom.make(Stream.fromEffectRepeat(Queue.take(answers)));
      const seen = yield* Queue.unbounded<AuthAccessSnapshot>();
      registry.subscribe(atom, (result) => {
        if (result._tag === "Success") Queue.offerUnsafe(seen, result.value.payload);
      });
      yield* Queue.offer(answers, empty());
      yield* Queue.take(seen);

      const staleSnapshot = rereadAuthAccess(registry, atom);
      const created = { id: "link", expiresAt: "2999-01-01T00:00:00.000Z", staleSnapshot };
      expect(staleSnapshot).not.toBeNull();
      expect(createdPairingLinkEnded(created, staleSnapshot, 0)).toBe(false);

      // The answer looks the same as the snapshot from before the link.
      yield* Queue.offer(answers, empty());
      let latest = yield* Queue.take(seen);
      if (latest === staleSnapshot) latest = yield* Queue.take(seen);
      expect(createdPairingLinkEnded(created, latest, 0)).toBe(true);
    }),
  );
});

it.effect("changes a client person using the selected environment and its credentials", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("selected-remote");
    const target = new BearerConnectionTarget({
      environmentId,
      label: "Remote",
      connectionId: "remote-connection",
    });
    const supervisor = EnvironmentSupervisor.of({
      target,
      state: yield* SubscriptionRef.make(AVAILABLE_CONNECTION_STATE),
      session: yield* SubscriptionRef.make<Option.Option<RpcSession>>(Option.none()),
      connect: Effect.void,
      disconnect: Effect.void,
      retryNow: Effect.void,
      prepared: yield* SubscriptionRef.make<Option.Option<PreparedConnection>>(
        Option.some({
          environmentId,
          label: "Remote",
          target,
          httpBaseUrl: "https://remote.test",
          socketUrl: "wss://remote.test/ws",
          httpAuthorization: { _tag: "Bearer" as const, token: "remote-token" },
        }),
      ),
    });
    const requests: Array<{ url: string; authorization: string | undefined }> = [];
    let forbidden = false;
    const http = HttpClient.make((request, url) => {
      requests.push({ url: url.href, authorization: request.headers.authorization });
      return Effect.succeed(
        HttpClientResponse.fromWeb(
          request,
          forbidden
            ? Response.json(
                {
                  _tag: "EnvironmentOperationForbiddenError",
                  code: "operation_forbidden",
                  reason: "unknown_person",
                  traceId: "denied",
                },
                { status: 403 },
              )
            : Response.json({ updated: true }),
        ),
      );
    });
    const environments = {
      run: (id: EnvironmentId, effect: Effect.Effect<unknown>) => {
        expect(id).toBe(environmentId);
        return Effect.provideService(effect, EnvironmentSupervisor, supervisor);
      },
    } as unknown as EnvironmentRegistry["Service"];
    const runtime = Atom.runtime(
      Layer.mergeAll(
        Layer.succeed(EnvironmentRegistry, environments),
        Layer.succeed(HttpClient.HttpClient, http),
      ),
    );
    const registry = AtomRegistry.make();
    yield* Effect.addFinalizer(() => Effect.sync(() => registry.dispose()));
    const result = yield* Effect.exit(
      createAuthEnvironmentAtoms(runtime).setClientPerson.run(registry, {
        environmentId,
        input: { sessionId: AuthSessionId.make("remote-session"), person: "Luke" },
      }),
    );
    expect(result).toMatchObject({ _tag: "Success", value: { updated: true } });
    expect(requests).toEqual([
      { url: "https://remote.test/api/auth/clients/person", authorization: "Bearer remote-token" },
    ]);
    forbidden = true;
    const denied = yield* Effect.exit(
      createAuthEnvironmentAtoms(runtime).setClientPerson.run(registry, {
        environmentId,
        input: { sessionId: AuthSessionId.make("remote-session"), person: "Unknown" },
      }),
    );
    expect(denied._tag).toBe("Failure");
    if (denied._tag === "Failure")
      expect(Cause.squash(denied.cause)).toMatchObject({
        _tag: "EnvironmentOperationForbiddenError",
        reason: "unknown_person",
      });
    expect(requests).toHaveLength(2);
    expect(requests[1]).toEqual(requests[0]);
  }).pipe(Effect.scoped),
);
