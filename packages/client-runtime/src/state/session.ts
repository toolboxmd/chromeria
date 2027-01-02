import * as Function from "effect/Function";
import {
  type AuthEnvironmentScope,
  AuthSessionState,
  sessionGrantsScope,
} from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { EnvironmentScopeRequiredError } from "@t3tools/contracts/environmentConnectHttp";
import {
  EnvironmentAuthInvalidError,
  EnvironmentOperationForbiddenError,
} from "@t3tools/contracts/environmentHttp";
import type { ServerConfig } from "@t3tools/contracts/server";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import { isHostCredentialRefusal } from "../connection/errors.ts";
import {
  ConnectionBlockedError,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "../connection/model.ts";
import type * as EnvironmentRegistry from "../connection/registry.ts";
import {
  RemoteEnvironmentAuthFetchError,
  RemoteEnvironmentAuthUndeclaredStatusError,
} from "../rpc/http.ts";
import type { RpcSession } from "../rpc/session.ts";
import { groupUpdates } from "./groupedUpdates.ts";
import {
  connectionChanges,
  EnvironmentSessions,
  initialConfigChanges,
  loadEnvironmentSessionState,
  preparedConnectionChanges,
  transportSessionChanges,
} from "./environmentSessions.ts";

export {
  fetchEnvironmentSessionState,
  loadEnvironmentSessionState,
  SessionHttpClientUnavailable,
} from "./environmentSessions.ts";
export * as EnvironmentSessions from "./environmentSessions.ts";

const SESSION_STATE_RETRY_BASE_MS = 2_000;
const SESSION_STATE_RETRY_MAX_MS = 60_000;

/**
 * How long a failed session state read waits before asking again, after `failures` failures in
 * a row on one connection: doubling from 2 seconds, at most a minute.
 */
export const sessionStateRetryDelayMs = (failures: number) =>
  Math.min(SESSION_STATE_RETRY_BASE_MS * 2 ** failures, SESSION_STATE_RETRY_MAX_MS);

const isEnvironmentAuthInvalidError = Schema.is(EnvironmentAuthInvalidError);
const isSessionPermissionError = Schema.is(
  Schema.Union([EnvironmentScopeRequiredError, EnvironmentOperationForbiddenError]),
);
const isSessionResponse = Schema.is(AuthSessionState);
const isConnectionBlockedError = Schema.is(ConnectionBlockedError);
const isUndeclaredStatusError = Schema.is(RemoteEnvironmentAuthUndeclaredStatusError);
const isAuthFetchError = Schema.is(RemoteEnvironmentAuthFetchError);

/**
 * True only when the host itself refused the credential or scope, never on a network drop
 * or clock-skew renewal error. Shared by session-scope checks and voice-startup fallbacks.
 */
export function isEnvironmentHostRejection(error: unknown): boolean {
  if (isUndeclaredStatusError(error)) {
    return error.status === 401 || error.status === 403;
  }
  if (isConnectionBlockedError(error)) {
    return isHostCredentialRefusal(error);
  }
  if (isEnvironmentAuthInvalidError(error)) {
    return error.dpopFailureReason !== "time_window";
  }
  // A twice-rejected relay credential arrives wrapping `authenticated: false`; a DPoP renewal
  // refusal arrives wrapping a server-hop `ConnectionBlockedError`.
  if (isAuthFetchError(error)) {
    return (
      isSessionResponse(error.cause) ||
      (isConnectionBlockedError(error.cause) && isHostCredentialRefusal(error.cause))
    );
  }
  return isSessionPermissionError(error);
}

/**
 * True only when the host said no: its session lacks the scope, or it rejected the credential.
 * A lookup that is still pending or failed on the network is not a denial.
 */
export function sessionDeniesScope(
  result: AsyncResult.AsyncResult<AuthSessionState, unknown>,
  scope: AuthEnvironmentScope,
): boolean {
  if (result._tag === "Success") return !sessionGrantsScope(result.value, scope);
  return result._tag === "Failure" && isSessionRejection(result.cause);
}

function isSessionRejection(cause: Cause.Cause<unknown>): boolean {
  return isEnvironmentHostRejection(Option.getOrNull(Cause.findErrorOption(cause)));
}

const sharedOrDirectSessionStream = <A>(
  select: (sessions: EnvironmentSessions["Service"]) => Stream.Stream<A>,
  fallback: Stream.Stream<A, never, EnvironmentRegistry.EnvironmentRegistry>,
) =>
  Stream.unwrap(
    Effect.serviceOption(EnvironmentSessions).pipe(
      Effect.map(Option.match({ onNone: () => fallback, onSome: select })),
    ),
  );

function makeEnvironmentSessionAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry.EnvironmentRegistry | R, E>,
) {
  const initialConfigAtom = Atom.family((environmentId: EnvironmentId) =>
    groupUpdates(
      runtime.atom(
        sharedOrDirectSessionStream(
          (sessions) => sessions.initialConfig(environmentId),
          initialConfigChanges(environmentId),
        ),
        { initialValue: Option.none() },
      ),
    ),
  );

  // This is only the bootstrap config captured when a transport session is
  // established. Consumers that need current provider/settings state must use
  // createServerEnvironmentAtoms(...).configValueAtom instead.
  const initialConfigValueAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get): ServerConfig | null =>
      Function.pipe(
        get(initialConfigAtom(environmentId)),
        AsyncResult.value,
        Option.flatten,
        Option.getOrNull,
      ),
    ).pipe(Atom.withLabel(`environment-config-value:${environmentId}`)),
  );

  const preparedConnectionAtom = Atom.family((environmentId: EnvironmentId) =>
    runtime.atom(
      sharedOrDirectSessionStream(
        (sessions) => sessions.preparedConnection(environmentId),
        preparedConnectionChanges(environmentId),
      ),
      {
        initialValue: Option.none<PreparedConnection>(),
      },
    ),
  );

  const preparedConnectionValueAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) =>
      AsyncResult.getOrElse(get(preparedConnectionAtom(environmentId)), () =>
        Option.none<PreparedConnection>(),
      ),
    ).pipe(Atom.withLabel(`environment-prepared-connection:${environmentId}`)),
  );

  const transportSessionAtom = Atom.family((environmentId: EnvironmentId) =>
    runtime.atom(
      sharedOrDirectSessionStream(
        (sessions) => sessions.transportSession(environmentId),
        transportSessionChanges(environmentId),
      ),
      { initialValue: Option.none() },
    ),
  );

  const connectionStateAtom = Atom.family((environmentId: EnvironmentId) =>
    runtime.atom(connectionChanges(environmentId).pipe(Stream.map(([state]) => state)), {
      initialValue: null as SupervisorConnectionState | null,
    }),
  );

  const blockedHostRefusalAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get): Option.Option<ConnectionBlockedError> => {
      const state = AsyncResult.getOrElse(get(connectionStateAtom(environmentId)), () => null);
      return state?.phase === "blocked" &&
        state.lastFailure !== null &&
        isConnectionBlockedError(state.lastFailure) &&
        isHostCredentialRefusal(state.lastFailure)
        ? Option.some(state.lastFailure)
        : Option.none();
    }).pipe(Atom.withLabel(`environment-blocked-host-refusal:${environmentId}`)),
  );

  const sessionStateAtom = Atom.family((environmentId: EnvironmentId) => {
    let consecutiveFailures = 0;
    let backoffConnection: RpcSession | null = null;
    return runtime
      .atom((get) => {
        // A host credential refusal blocks reconnect before any socket opens, so report it
        // directly instead of hanging behind the missing transport.
        const blockedRefusal = get(blockedHostRefusalAtom(environmentId));
        let read: Effect.Effect<
          AuthSessionState,
          Effect.Error<ReturnType<typeof loadEnvironmentSessionState>> | ConnectionBlockedError
        >;
        if (Option.isSome(blockedRefusal)) {
          read = Effect.fail(blockedRefusal.value);
        } else {
          const prepared = Option.getOrNull(get(preparedConnectionValueAtom(environmentId)));
          // Each established connection fetches anew, and a failure retries while it stays up,
          // so a fetch that failed mid-reconnect cannot outlive the socket that recovered.
          const connection = AsyncResult.getOrElse(get(transportSessionAtom(environmentId)), () =>
            Option.none(),
          );
          if (prepared === null || Option.isNone(connection)) {
            return Effect.never;
          }
          if (connection.value !== backoffConnection) {
            backoffConnection = connection.value;
            consecutiveFailures = 0;
          }
          read = loadEnvironmentSessionState(prepared);
        }
        return read.pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              consecutiveFailures = 0;
            }),
          ),
          Effect.tapError(() => {
            const delayMs = sessionStateRetryDelayMs(consecutiveFailures);
            consecutiveFailures += 1;
            return Effect.sleep(delayMs).pipe(
              Effect.andThen(Effect.sync(() => get.refreshSelf())),
              Effect.forkScoped,
            );
          }),
        );
      })
      .pipe(
        Atom.swr({ staleTime: 30_000, revalidateOnMount: true }),
        Atom.setIdleTTL(5 * 60_000),
        Atom.withLabel(`environment-session-state:${environmentId}`),
      );
  });

  const sessionStateValueAtom = Atom.family((environmentId: EnvironmentId) =>
    Atom.make(
      (get): AuthSessionState | null =>
        AsyncResult.getOrElse(get(sessionStateAtom(environmentId)), () => null) ?? null,
    ).pipe(Atom.withLabel(`environment-session-state-value:${environmentId}`)),
  );

  return {
    initialConfigAtom,
    initialConfigValueAtom,
    preparedConnectionAtom,
    preparedConnectionValueAtom,
    sessionStateAtom,
    sessionStateValueAtom,
    transportSessionAtom,
  };
}

const sessionAtomsByRuntime = new WeakMap<object, ReturnType<typeof makeEnvironmentSessionAtoms>>();

export function createEnvironmentSessionAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry.EnvironmentRegistry | R, E>,
): ReturnType<typeof makeEnvironmentSessionAtoms<R, E>> {
  const existing = sessionAtomsByRuntime.get(runtime);
  if (existing) return existing as ReturnType<typeof makeEnvironmentSessionAtoms<R, E>>;
  const atoms = makeEnvironmentSessionAtoms(runtime);
  sessionAtomsByRuntime.set(runtime, atoms);
  return atoms;
}
