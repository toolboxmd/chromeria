/**
 * Credentials for the Device panel's media requests via `/api/device-hub/*`. `<img>`, `EventSource`
 * and `WebSocket` cannot send bearer or DPoP headers, so those connections pass a short-lived
 * `wsTicket`; cookie sessions send the cookie. Callers obtain fresh access when reconnecting.
 */
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as DateTime from "effect/DateTime";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { DeviceViewerAccess } from "@t3tools/contracts/device";
import type { PreviewViewerAccess } from "@t3tools/contracts/preview";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import * as Atom from "effect/reactivity/Atom";
import type { EnvironmentRegistry } from "../connection/registry.ts";
import { createEnvironmentSessionAtoms } from "./session.ts";
import type { AtomCommand } from "./runtime.ts";
import type * as HttpClient from "effect/http/HttpClient";

import { issueWebSocketTicketWithFallback } from "../authorization/remote.ts";
import * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import type { PreparedConnection } from "../connection/model.ts";
import { environmentEndpointUrl } from "../environment/endpoint.ts";
import * as ManagedRelay from "../relay/managedRelay.ts";
import type { RemoteEnvironmentRequestError } from "../rpc/http.ts";
import { executeAuthenticatedEnvironmentHttpRequest } from "./environmentHttpAuth.ts";
import type { DeviceHubAccess } from "../device/hubAccess.ts";

export { type DeviceHubAccess, withDeviceHubQuery } from "../device/hubAccess.ts";

const resourceViewerAccess = (
  prepared: PreparedConnection,
  access: DeviceViewerAccess | PreviewViewerAccess,
  operation: "view" | "control",
): DeviceHubAccess => {
  // Only canonical fixed resource routes are admitted, always on the source origin.
  const base = environmentEndpointUrl(
    prepared.httpBaseUrl,
    "hubBasePath" in access ? access.hubBasePath : access.streamBasePath,
  );
  return {
    httpBase: base,
    wsBase: base.replace(/^http/, "ws"),
    query: { viewerTicket: access.ticket },
    credentials: false,
    canOperate: operation === "control",
    viewer: { id: access.viewerId, expiresAt: access.expiresAt },
    expiresAt: Date.parse(access.expiresAt),
  };
};

const TICKET_TIMEOUT_MS = 8_000;

/** Reusable across media requests until it expires; only for connections that send credentials. */
export const mintMediaTicket = Effect.fn("clientRuntime.state.mintMediaTicket")(function* (
  prepared: PreparedConnection,
) {
  const signer = yield* Effect.serviceOption(ManagedRelay.ManagedRelayDpopSigner);
  const remoteAuthorization = yield* Effect.serviceOption(
    RemoteEnvironmentAuthorization.RemoteEnvironmentAuthorization,
  );
  // Each attempt signs its own URL, so the bare-path fallback carries a matching DPoP proof.
  return yield* issueWebSocketTicketWithFallback("media", (use) =>
    executeAuthenticatedEnvironmentHttpRequest({
      prepared,
      signer,
      remoteAuthorization,
      group: "auth",
      method: "POST",
      url: (urls) =>
        use === undefined ? urls.webSocketTicket() : urls.webSocketTicketFor({ params: { use } }),
      timeoutMs: TICKET_TIMEOUT_MS,
      request: ({ client, headers }) =>
        use === undefined
          ? client.webSocketTicket({ headers })
          : client.webSocketTicketFor({ headers, params: { use } }),
    }),
  );
});

export const resolveDeviceHubAccess = Effect.fn("clientRuntime.state.resolveDeviceHubAccess")(
  function* (input: {
    readonly prepared: PreparedConnection;
    readonly hubBasePath: string;
  }): Effect.fn.Return<DeviceHubAccess, RemoteEnvironmentRequestError, HttpClient.HttpClient> {
    const httpBase = environmentEndpointUrl(input.prepared.httpBaseUrl, input.hubBasePath);
    const wsBase = httpBase.replace(/^http/, "ws");
    if (input.prepared.httpAuthorization === null) {
      return { httpBase, wsBase, query: {}, credentials: true };
    }
    const ticket = yield* mintMediaTicket(input.prepared);
    return {
      httpBase,
      wsBase,
      query: { wsTicket: Redacted.value(ticket.ticket) },
      expiresAt: DateTime.toEpochMillis(ticket.expiresAt),
      credentials: false,
    };
  },
);

/** One mounted source view owns its lease; hiding it releases only that lease. */
export function createResourceViewerAccessAtomFamily<
  R,
  ER,
  I extends { readonly operation: "view" | "control" },
  A extends DeviceViewerAccess | PreviewViewerAccess,
  E,
  EC,
>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, ER>,
  options: {
    readonly input: Schema.Decoder<I>;
    readonly open: AtomCommand<{ readonly environmentId: EnvironmentId; readonly input: I }, A, E>;
    readonly renew?: AtomCommand<
      { readonly environmentId: EnvironmentId; readonly input: I },
      A,
      E
    >;
    readonly close: AtomCommand<
      { readonly environmentId: EnvironmentId; readonly input: { readonly viewerId: string } },
      boolean,
      EC
    >;
  },
) {
  const sessions = createEnvironmentSessionAtoms(runtime);
  const decodeKey = Schema.decodeUnknownSync(
    Schema.fromJsonString(Schema.Tuple([EnvironmentId, options.input, Schema.String])),
  );
  const family = Atom.family((key: string) => {
    const [environmentId, input] = decodeKey(key);
    return runtime
      .atom((get) => {
        const prepared = get(sessions.preparedConnectionValueAtom(environmentId));
        if (Option.isNone(prepared)) return Effect.never;
        const run = <V, F>(command: AtomCommand<V, A, F>, value: V) =>
          command.run(get.registry, value);
        return Effect.gen(function* () {
          const access = yield* Effect.acquireRelease(
            run(options.open, { environmentId, input }),
            (access) =>
              options.close
                .run(get.registry, {
                  environmentId,
                  input: { viewerId: access.viewerId },
                })
                .pipe(Effect.timeoutOption("5 seconds"), Effect.ignore),
          );
          const resolved = resourceViewerAccess(prepared.value, access, input.operation);
          const renew = options.renew;
          if (renew === undefined) return resolved;
          const services = yield* Effect.context<never>();
          const runPromise = Effect.runPromiseWith(services);
          return {
            ...resolved,
            requestCurrentAccess: async () => {
              const renewed = await runPromise(
                run(renew, {
                  environmentId,
                  input: { ...input, viewerId: access.viewerId },
                }),
              );
              if (renewed.viewerId !== access.viewerId)
                throw new Error("The resource viewer changed during admission.");
              return resourceViewerAccess(prepared.value, renewed, input.operation);
            },
          };
        });
      })
      .pipe(Atom.setIdleTTL(0));
  });
  return (target: {
    readonly environmentId: EnvironmentId;
    readonly input: I;
    readonly viewerKey?: string;
  }) => family(JSON.stringify([target.environmentId, target.input, target.viewerKey ?? ""]));
}
