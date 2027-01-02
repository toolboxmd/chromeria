import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ORCHESTRATION_PROTOCOL_VERSION } from "@t3tools/contracts/environment";
import type { RelayEnvironmentStatusResponse } from "@t3tools/contracts/relay";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as TokenStore from "../authorization/tokenStore.ts";
import * as ClientCapabilities from "../platform/capabilities.ts";
import * as Persistence from "../platform/persistence.ts";
import * as RelayEnvironmentDiscovery from "../relay/discovery.ts";
import {
  BearerConnectionCredential,
  BearerConnectionProfile,
  BearerConnectionRegistration,
  type ConnectionCredential,
  type ConnectionProfile,
  type ConnectionRegistration,
  PrimaryConnectionRegistration,
} from "./catalog.ts";
import * as Connectivity from "./connectivity.ts";
import * as ConnectionCredentialStore from "./credentialStore.ts";
import * as ConnectionDriver from "./driver.ts";
import { watchAccountRelayRoutes } from "./layer.ts";
import {
  BearerConnectionTarget,
  ConnectionBlockedError,
  ConnectionTransientError,
  PrimaryConnectionTarget,
  RelayConnectionTarget,
  type ConnectionTarget,
} from "./model.ts";
import * as ConnectionProfileStore from "./profileStore.ts";
import * as EnvironmentRegistry from "./registry.ts";
import { connectionRouteId } from "./routes.ts";
import * as ConnectionWakeups from "./wakeups.ts";

const TARGET = new PrimaryConnectionTarget({
  environmentId: EnvironmentId.make("environment-1"),
  label: "Test environment",
  httpBaseUrl: "https://environment.example.test",
  wsBaseUrl: "wss://environment.example.test",
});
const RELAY_TARGET = new RelayConnectionTarget({
  environmentId: EnvironmentId.make("environment-relay"),
  label: "Relay environment",
});
const SECOND_RELAY_TARGET = new RelayConnectionTarget({
  environmentId: EnvironmentId.make("environment-relay-2"),
  label: "Second relay environment",
});
const BEARER_TARGET = new BearerConnectionTarget({
  environmentId: EnvironmentId.make("environment-bearer"),
  label: "Bearer environment",
  connectionId: "bearer-connection",
});
const BEARER_PROFILE = new BearerConnectionProfile({
  connectionId: BEARER_TARGET.connectionId,
  environmentId: BEARER_TARGET.environmentId,
  label: BEARER_TARGET.label,
  httpBaseUrl: "https://bearer.example.test",
  wsBaseUrl: "wss://bearer.example.test",
});
const BEARER_CREDENTIAL = new BearerConnectionCredential({
  token: "bearer-token",
});

function replaceRoutes(
  current: ReadonlyArray<ConnectionTarget>,
  environmentId: EnvironmentId,
  routes: ReadonlyArray<ConnectionTarget>,
): ReadonlyArray<ConnectionTarget> {
  const firstIndex = current.findIndex((target) => target.environmentId === environmentId);
  const others = current.filter((target) => target.environmentId !== environmentId);
  const insertAt =
    firstIndex === -1
      ? others.length
      : current.slice(0, firstIndex).filter((target) => target.environmentId !== environmentId)
          .length;
  return [...others.slice(0, insertAt), ...routes, ...others.slice(insertAt)];
}

const mapRef = <K, V>(ref: Ref.Ref<Map<K, V>>, update: (next: Map<K, V>) => void) =>
  Ref.update(ref, (current) => {
    const next = new Map(current);
    update(next);
    return next;
  });

// Registry persistence and connection attempts as plain in-memory records: these cases watch
// what the registry stores, never a live session.
const makeHarness = Effect.fn("TestAccountRelayRoutes.makeHarness")(function* (
  initialTargets: ReadonlyArray<ConnectionTarget>,
  initialProfiles: ReadonlyArray<ConnectionProfile> = [],
  initialCredentials: ReadonlyArray<readonly [string, ConnectionCredential]> = [],
  options?: {
    readonly beforeRegistrationRegister?: (
      registration: ConnectionRegistration,
    ) => Effect.Effect<void, Persistence.ConnectionPersistenceError>;
    readonly beforeRegistrationSetRoutes?: Effect.Effect<
      void,
      Persistence.ConnectionPersistenceError
    >;
    readonly initialDisabled?: ReadonlyArray<EnvironmentId>;
  },
) {
  const storedTargets = yield* Ref.make<ReadonlyArray<ConnectionTarget>>(initialTargets);
  const cloudIdentity = yield* Ref.make<Option.Option<ClientCapabilities.CloudSessionIdentity>>(
    Option.some({ accountId: "account-1" }),
  );
  const discoveryState = yield* SubscriptionRef.make(
    RelayEnvironmentDiscovery.EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
  );
  const cacheClears = yield* Ref.make<ReadonlyArray<EnvironmentId>>([]);
  const ownedDataClears = yield* Ref.make<ReadonlyArray<EnvironmentId>>([]);
  const connectAttempts = yield* Ref.make(0);
  const storedProfiles = yield* Ref.make(
    new Map(initialProfiles.map((profile) => [profile.connectionId, profile])),
  );
  const storedCredentials = yield* Ref.make(new Map(initialCredentials));
  const storedDisabled = yield* Ref.make<ReadonlySet<EnvironmentId>>(
    new Set(options?.initialDisabled ?? []),
  );
  const storedPinned = yield* Ref.make<ReadonlySet<EnvironmentId>>(new Set());

  const targetStore = Persistence.ConnectionTargetStore.of({
    list: Ref.get(storedTargets),
    listDisabled: Ref.get(storedDisabled).pipe(Effect.map((ids) => [...ids])),
    listRemoved: Effect.succeed([]),
    listUnlisted: Effect.succeed([]),
    listPinned: Ref.get(storedPinned).pipe(Effect.map((ids) => [...ids])),
    listLastConnectedRoutes: Effect.succeed(new Map()),
  });
  const registrationStore = Persistence.ConnectionRegistrationStore.of({
    register: (registration, routes) =>
      Effect.gen(function* () {
        yield* options?.beforeRegistrationRegister?.(registration) ?? Effect.void;
        yield* Ref.update(storedTargets, (current) =>
          replaceRoutes(current, registration.target.environmentId, routes),
        );
        if (registration._tag === "BearerConnectionRegistration") {
          yield* mapRef(storedProfiles, (next) =>
            next.set(registration.profile.connectionId, registration.profile),
          );
          yield* mapRef(storedCredentials, (next) =>
            next.set(registration.target.connectionId, registration.credential),
          );
        }
      }),
    setRoutes: (environmentId, routes) =>
      (options?.beforeRegistrationSetRoutes ?? Effect.void).pipe(
        Effect.andThen(
          Ref.update(storedTargets, (current) => replaceRoutes(current, environmentId, routes)),
        ),
      ),
    remove: (environmentId, removal) =>
      Ref.update(storedTargets, (current) =>
        current.filter(
          (target) =>
            target.environmentId !== environmentId ||
            (removal?.connectOnly === true && target._tag !== "RelayConnectionTarget"),
        ),
      ),
    setEnabled: (environmentId, enabled) =>
      Ref.update(storedDisabled, (current) => {
        const next = new Set(current);
        if (enabled) next.delete(environmentId);
        else next.add(environmentId);
        return next;
      }),
    forgetRemoved: Effect.void,
    setPinned: (environmentId, pinned) =>
      Ref.update(storedPinned, (current) => {
        const next = new Set(current);
        if (pinned) next.add(environmentId);
        else next.delete(environmentId);
        return next;
      }),
    setLastConnectedRoute: () => Effect.void,
  });
  const cacheStore = Persistence.EnvironmentCacheStore.of({
    loadShell: () => Effect.succeedNone,
    saveShell: () => Effect.void,
    loadThread: () => Effect.succeedNone,
    saveThread: () => Effect.void,
    saveThreadIfNewer: () => Effect.succeed(false),
    removeThread: () => Effect.void,
    loadServerConfig: () => Effect.succeedNone,
    saveServerConfig: () => Effect.void,
    loadVcsRefs: () => Effect.succeedNone,
    saveVcsRefs: () => Effect.void,
    removeVcsRefs: () => Effect.void,
    clearVcsRefs: () => Effect.void,
    clear: (environmentId) =>
      Ref.update(cacheClears, (environmentIds) => [...environmentIds, environmentId]),
  });
  const profileStore = ConnectionProfileStore.ConnectionProfileStore.of({
    get: (connectionId) =>
      Ref.get(storedProfiles).pipe(
        Effect.map((current) => Option.fromUndefinedOr(current.get(connectionId))),
      ),
    put: (profile) => mapRef(storedProfiles, (next) => next.set(profile.connectionId, profile)),
    remove: (connectionId) => mapRef(storedProfiles, (next) => next.delete(connectionId)),
  });
  const credentialStore = ConnectionCredentialStore.ConnectionCredentialStore.of({
    get: (connectionId) =>
      Ref.get(storedCredentials).pipe(
        Effect.map((current) => Option.fromUndefinedOr(current.get(connectionId))),
      ),
    put: (connectionId, credential) =>
      mapRef(storedCredentials, (next) => next.set(connectionId, credential)),
    remove: (connectionId) => mapRef(storedCredentials, (next) => next.delete(connectionId)),
  });
  const tokenStore = TokenStore.RemoteDpopAccessTokenStore.of({
    get: () => Effect.succeedNone,
    put: () => Effect.void,
    remove: () => Effect.void,
    markTunnelFailed: () => Effect.void,
  });
  const sshGateway = ClientCapabilities.SshEnvironmentGateway.of({
    provision: () => Effect.die(new Error("SSH provisioning is not used.")),
    prepare: () => Effect.die(new Error("SSH preparation is not used.")),
    disconnect: () => Effect.void,
  });
  const driver = ConnectionDriver.ConnectionDriver.of({
    connect: () =>
      Ref.update(connectAttempts, (count) => count + 1).pipe(Effect.andThen(Effect.never)),
    preflight: () => Effect.succeed<ConnectionDriver.RoutePreflight>("unchecked"),
    checkHost: () => Effect.succeed<ConnectionDriver.RouteCheck>("unchecked"),
  });

  const layer = EnvironmentRegistry.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(Persistence.ConnectionTargetStore, targetStore),
        Layer.succeed(Persistence.ConnectionRegistrationStore, registrationStore),
        Layer.succeed(ConnectionProfileStore.ConnectionProfileStore, profileStore),
        Layer.succeed(ConnectionCredentialStore.ConnectionCredentialStore, credentialStore),
        Layer.succeed(TokenStore.RemoteDpopAccessTokenStore, tokenStore),
        Layer.succeed(ClientCapabilities.SshEnvironmentGateway, sshGateway),
        Layer.succeed(ClientCapabilities.CloudSession, {
          identity: Ref.get(cloudIdentity),
          clerkToken: Effect.die("Registry reconciliation never reads a token"),
        }),
        Layer.succeed(RelayEnvironmentDiscovery.RelayEnvironmentDiscovery, {
          state: discoveryState,
          refresh: Effect.void,
          relist: Effect.void,
          check: () => Effect.void,
        }),
        Layer.succeed(
          Connectivity.Connectivity,
          Connectivity.Connectivity.of({ status: Effect.succeed("online"), changes: Stream.never }),
        ),
        Layer.succeed(
          ConnectionWakeups.ConnectionWakeups,
          ConnectionWakeups.ConnectionWakeups.of({ changes: Stream.never }),
        ),
        Layer.succeed(ConnectionDriver.ConnectionDriver, driver),
        Layer.succeed(Persistence.EnvironmentCacheStore, cacheStore),
        Layer.succeed(
          Persistence.EnvironmentOwnedDataCleanup,
          Persistence.EnvironmentOwnedDataCleanup.of({
            clear: (environmentId) =>
              Ref.update(ownedDataClears, (environmentIds) => [...environmentIds, environmentId]),
          }),
        ),
      ),
    ),
  );

  return {
    layer,
    cloudIdentity,
    discoveryState,
    storedTargets,
    storedCredentials,
    cacheClears,
    ownedDataClears,
    connectAttempts,
  };
});

describe("account relay route learning", () => {
  const lan = new BearerConnectionProfile({
    ...BEARER_PROFILE,
    httpBaseUrl: "http://192.168.1.10:3773/",
    wsBaseUrl: "ws://192.168.1.10:3773/",
  });
  const tailnet = new BearerConnectionTarget({ ...BEARER_TARGET, connectionId: "tailnet" });
  const tailnetProfile = new BearerConnectionProfile({
    ...BEARER_PROFILE,
    connectionId: tailnet.connectionId,
    httpBaseUrl: "https://desk.tail1234.ts.net/",
    wsBaseUrl: "wss://desk.tail1234.ts.net/",
  });
  const discovered = (options?: {
    readonly environmentId?: EnvironmentId;
    readonly providerKind?: "cloudflare_tunnel" | "manual" | "t3_relay";
    readonly protocolVersion?: number;
  }): RelayEnvironmentDiscovery.RelayDiscoveredEnvironment => {
    const environmentId = options?.environmentId ?? BEARER_TARGET.environmentId;
    const environment = {
      environmentId,
      label: "Account label",
      endpoint: {
        httpBaseUrl: "https://desk.example.test/",
        wsBaseUrl: "wss://desk.example.test/",
        providerKind: options?.providerKind ?? "cloudflare_tunnel",
      },
      linkedAt: "2026-10-15T00:00:00Z",
    };
    return {
      environment,
      availability: "online",
      error: Option.none(),
      status: Option.some({
        environmentId,
        endpoint: environment.endpoint,
        status: "online",
        checkedAt: "2026-10-15T00:00:00Z",
        descriptor: {
          environmentId,
          label: "Account label",
          platform: { os: "linux", arch: "x64" },
          serverVersion: "1.0.0",
          orchestrationProtocolVersion: options?.protocolVersion ?? ORCHESTRATION_PROTOCOL_VERSION,
          capabilities: { repositoryIdentity: true },
        },
      }),
    };
  };
  const listing = (
    identity: Option.Option<ClientCapabilities.CloudSessionIdentity>,
    records: ReadonlyArray<RelayEnvironmentDiscovery.RelayDiscoveredEnvironment>,
  ): RelayEnvironmentDiscovery.RelayEnvironmentDiscoveryState => ({
    ...RelayEnvironmentDiscovery.EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
    listedSession: identity,
    environments: new Map(records.map((entry) => [entry.environment.environmentId, entry])),
  });

  it.effect(
    "automatically persists relay last for a saved server without changing its tokens or enabled state",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness(
          [BEARER_TARGET, tailnet],
          [lan, tailnetProfile],
          [[BEARER_TARGET.connectionId, BEARER_CREDENTIAL]],
          { initialDisabled: [BEARER_TARGET.environmentId] },
        );
        yield* Effect.gen(function* () {
          const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
          yield* SubscriptionRef.set(
            harness.discoveryState,
            listing(yield* Ref.get(harness.cloudIdentity), [discovered()]),
          );
          yield* watchAccountRelayRoutes().pipe(
            Effect.provideService(RelayEnvironmentDiscovery.RelayEnvironmentDiscovery, {
              state: harness.discoveryState,
              refresh: Effect.void,
              relist: Effect.void,
              check: () => Effect.void,
            }),
            Effect.forkScoped,
          );
          const entry = yield* SubscriptionRef.changes(registry.entries).pipe(
            Stream.map((entries) => entries.get(BEARER_TARGET.environmentId)),
            Stream.filter(
              (entry) =>
                entry?.alternateRoutes?.some(
                  (route) => route.target._tag === "RelayConnectionTarget",
                ) === true,
            ),
            Stream.runHead,
            Effect.map(Option.getOrThrow),
          );
          expect(entry?.enabled).toBe(false);
          expect((yield* Ref.get(harness.storedTargets)).map(connectionRouteId)).toEqual([
            BEARER_TARGET.connectionId,
            "tailnet",
            "relay",
          ]);
          expect((yield* Ref.get(harness.storedTargets)).at(-1)?.label).toBe(BEARER_TARGET.label);
          expect(yield* Ref.get(harness.storedCredentials)).toEqual(
            new Map([[BEARER_TARGET.connectionId, BEARER_CREDENTIAL]]),
          );
          yield* registry.reconcileRelayRoutes;
          expect(yield* Ref.get(harness.connectAttempts)).toBe(0);
        }).pipe(Effect.provide(harness.layer), Effect.scoped);
      }),
  );

  it.effect("requires a current successful listing and a managed compatible health result", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness([BEARER_TARGET], [lan]);
      yield* Effect.gen(function* () {
        const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
        const identity = yield* Ref.get(harness.cloudIdentity);
        const healthy = listing(identity, [discovered()]);
        const checking = {
          ...discovered(),
          availability: "checking" as const,
          status: Option.none<RelayEnvironmentStatusResponse>(),
        };
        const variants = [
          listing(identity, [discovered({ providerKind: "manual" })]),
          listing(identity, [discovered({ providerKind: "t3_relay" })]),
          listing(identity, [checking]),
          listing(identity, [discovered({ protocolVersion: ORCHESTRATION_PROTOCOL_VERSION + 1 })]),
          listing(identity, [{ ...discovered(), availability: "offline" as const }]),
          { ...healthy, listedSession: Option.none<ClientCapabilities.CloudSessionIdentity>() },
          { ...healthy, listedSession: Option.some({ accountId: "account-1" }) },
          { ...healthy, offline: true },
          {
            ...healthy,
            error: Option.some(
              new ConnectionTransientError({ reason: "network", detail: "Listing failed" }),
            ),
          },
          listing(identity, [discovered({ environmentId: SECOND_RELAY_TARGET.environmentId })]),
        ];
        for (const state of variants) {
          yield* SubscriptionRef.set(harness.discoveryState, state);
          yield* registry.reconcileRelayRoutes;
          expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
        }
        // Sign-out also fences an otherwise valid cached listing.
        yield* SubscriptionRef.set(harness.discoveryState, healthy);
        yield* Ref.set(harness.cloudIdentity, Option.none());
        yield* registry.reconcileRelayRoutes;
        expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
        yield* Ref.set(harness.cloudIdentity, identity);
        yield* registry.setCompatibility(
          BEARER_TARGET.environmentId,
          new ConnectionBlockedError({ reason: "unsupported", detail: "Unsupported saved server" }),
        );
        yield* registry.reconcileRelayRoutes;
        expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
        yield* registry.reconcilePlatform([new PrimaryConnectionRegistration({ target: TARGET })]);
        yield* SubscriptionRef.set(
          harness.discoveryState,
          listing(identity, [discovered({ environmentId: TARGET.environmentId })]),
        );
        yield* registry.reconcileRelayRoutes;
        expect(
          (yield* SubscriptionRef.get(registry.entries)).get(TARGET.environmentId)?.alternateRoutes,
        ).toBeUndefined();
      }).pipe(Effect.provide(harness.layer), Effect.scoped);
    }),
  );

  it.effect(
    "removes an unlinked or downgraded relay, but retains it through failed refreshes and offline health",
    () =>
      Effect.gen(function* () {
        const harness = yield* makeHarness(
          [BEARER_TARGET],
          [lan],
          [[BEARER_TARGET.connectionId, BEARER_CREDENTIAL]],
        );
        yield* Effect.gen(function* () {
          const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
          const identity = yield* Ref.get(harness.cloudIdentity);
          const healthy = listing(identity, [discovered()]);
          yield* SubscriptionRef.set(harness.discoveryState, healthy);
          yield* registry.reconcileRelayRoutes;
          yield* SubscriptionRef.set(
            harness.discoveryState,
            RelayEnvironmentDiscovery.EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
          );
          yield* registry.reconcileRelayRoutes;
          expect(yield* Ref.get(harness.storedTargets)).toHaveLength(2);
          yield* SubscriptionRef.set(
            harness.discoveryState,
            listing(identity, [
              { ...discovered(), availability: "offline", status: Option.none() },
            ]),
          );
          yield* registry.reconcileRelayRoutes;
          expect(yield* Ref.get(harness.storedTargets)).toHaveLength(2);
          yield* SubscriptionRef.set(
            harness.discoveryState,
            listing(identity, [discovered({ providerKind: "manual" })]),
          );
          yield* registry.reconcileRelayRoutes;
          expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
          yield* SubscriptionRef.set(harness.discoveryState, healthy);
          yield* registry.reconcileRelayRoutes;
          yield* registry.dropUnlisted(new Set(), { adopt: yield* registry.relayGeneration });
          expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
          expect(
            (yield* Ref.get(harness.storedCredentials)).get(BEARER_TARGET.connectionId),
          ).toEqual(BEARER_CREDENTIAL);
          expect(yield* Ref.get(harness.ownedDataClears)).toEqual([]);
        }).pipe(Effect.provide(harness.layer), Effect.scoped);
      }),
  );

  it.effect("drops an unlinked relay-only entry but keeps its local data", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness([RELAY_TARGET]);
      yield* Effect.gen(function* () {
        const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
        yield* registry.dropUnlisted(new Set(), { adopt: yield* registry.relayGeneration });
        expect(yield* Ref.get(harness.storedTargets)).toEqual([]);
        expect(yield* Ref.get(harness.cacheClears)).toEqual([]);
        expect(yield* Ref.get(harness.ownedDataClears)).toEqual([]);
      }).pipe(Effect.provide(harness.layer), Effect.scoped);
    }),
  );

  it.effect("drains an in-flight automatic write before sign-out snapshots relay routes", () =>
    Effect.gen(function* () {
      const writing = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = yield* makeHarness([BEARER_TARGET], [lan], [], {
        beforeRegistrationSetRoutes: Deferred.succeed(writing, undefined).pipe(
          Effect.andThen(Deferred.await(release)),
        ),
      });
      yield* Effect.gen(function* () {
        const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
        yield* SubscriptionRef.set(
          harness.discoveryState,
          listing(yield* Ref.get(harness.cloudIdentity), [discovered()]),
        );
        const adding = yield* registry.reconcileRelayRoutes.pipe(Effect.forkChild);
        yield* Deferred.await(writing);
        yield* Ref.set(harness.cloudIdentity, Option.none());
        const cleanup = yield* registry
          .removeRelayEnvironments()
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(adding);
        yield* Fiber.join(cleanup);
        expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
        expect(
          (yield* SubscriptionRef.get(registry.entries)).get(BEARER_TARGET.environmentId)
            ?.alternateRoutes,
        ).toBeUndefined();
      }).pipe(Effect.provide(harness.layer), Effect.scoped);
    }),
  );

  it.effect("rechecks session identity after waiting for the environment lease", () =>
    Effect.gen(function* () {
      const locked = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = yield* makeHarness([BEARER_TARGET], [lan], [], {
        beforeRegistrationRegister: () =>
          Deferred.succeed(locked, undefined).pipe(Effect.andThen(Deferred.await(release))),
      });
      yield* Effect.gen(function* () {
        const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
        yield* SubscriptionRef.set(
          harness.discoveryState,
          listing(yield* Ref.get(harness.cloudIdentity), [discovered()]),
        );
        const registration = yield* registry
          .register(
            new BearerConnectionRegistration({
              target: BEARER_TARGET,
              profile: lan,
              credential: BEARER_CREDENTIAL,
            }),
          )
          .pipe(Effect.forkChild);
        yield* Deferred.await(locked);
        const reconciling = yield* registry.reconcileRelayRoutes.pipe(
          Effect.forkChild({ startImmediately: true }),
        );
        yield* Ref.set(harness.cloudIdentity, Option.some({ accountId: "account-2" }));
        const cleanup = yield* registry.removeRelayEnvironments().pipe(Effect.forkChild);
        yield* Deferred.succeed(release, undefined);
        yield* Fiber.join(registration);
        yield* Fiber.join(reconciling);
        yield* Fiber.join(cleanup);
        expect(yield* Ref.get(harness.storedTargets)).toEqual([BEARER_TARGET]);
      }).pipe(Effect.provide(harness.layer), Effect.scoped);
    }),
  );
});
