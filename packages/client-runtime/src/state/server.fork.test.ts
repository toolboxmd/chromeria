import { EnvironmentId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import {
  SCHEDULED_TASK_RUNS_WS_METHODS,
  type ScheduledTaskRunRecord,
} from "@t3tools/contracts/scheduledTaskRuns";
import type { ServerConfig, ServerConfigStreamEvent } from "@t3tools/contracts/server";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";

import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "../connection/model.ts";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import * as Persistence from "../platform/persistence.ts";
import type { WsRpcProtocolClient } from "../rpc/protocol.ts";
import type { RpcSession } from "../rpc/session.ts";
import * as EnvironmentServers from "./environmentServers.ts";
import { createServerEnvironmentAtoms } from "./server.ts";

const CONFIG = {
  availableEditors: [],
  issues: [],
  keybindings: {},
  keybindingsConfigPath: null,
  observability: null,
  providers: [],
  settings: {},
  environment: { capabilities: { environmentThemes: true } },
} as unknown as ServerConfig;

const TARGET = new PrimaryConnectionTarget({
  environmentId: EnvironmentId.make("environment-1"),
  label: "Test environment",
  httpBaseUrl: "https://environment.example.test",
  wsBaseUrl: "wss://environment.example.test",
});

function session(client: WsRpcProtocolClient): RpcSession {
  return {
    client,
    initialConfig: Effect.succeed(CONFIG),
    subscribeServerConfig: (input = {}) => client.subscribeServerConfig(input),
    ready: Effect.void,
    socketOpened: Effect.void,
    probe: Effect.void,
    inboundFrames: Effect.succeed(0),
    awaitingReply: Effect.succeed(false),
    closed: Effect.never,
  };
}

describe("server config cache", () => {
  it.effect("never stores or restores an account's credits from cached configuration", () =>
    Effect.gen(function* () {
      // An account's credits come from a live snapshot only: never stored, never restored.
      const provider = { instanceId: "codex", driver: "codex" };
      const credited = (balance: number) =>
        [{ ...provider, credits: { readAt: "2026-11-26T15:30:00.000Z", balance } }] as never;
      const events = yield* Queue.unbounded<ServerConfigStreamEvent>();
      const client = {
        [WS_METHODS.subscribeServerConfig]: () => Stream.fromQueue(events),
      } as unknown as WsRpcProtocolClient;
      const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
        target: TARGET,
        state: yield* SubscriptionRef.make(AVAILABLE_CONNECTION_STATE),
        session: yield* SubscriptionRef.make(Option.some(session(client))),
        prepared: yield* SubscriptionRef.make(Option.none<PreparedConnection>()),
        connect: Effect.void,
        disconnect: Effect.void,
        retryNow: Effect.void,
      } satisfies EnvironmentSupervisor.EnvironmentSupervisor["Service"]);
      const savedConfigs = yield* Queue.unbounded<ServerConfig>();
      const cache = Persistence.EnvironmentCacheStore.of({
        loadShell: () => Effect.succeedNone,
        saveShell: () => Effect.void,
        loadThread: () => Effect.succeedNone,
        saveThread: () => Effect.void,
        saveThreadIfNewer: () => Effect.succeed(false),
        removeThread: () => Effect.void,
        loadServerConfig: () => Effect.succeedSome({ ...CONFIG, providers: credited(111) }),
        saveServerConfig: (_environmentId, config) => Queue.offer(savedConfigs, config),
        loadVcsRefs: () => Effect.succeedNone,
        saveVcsRefs: () => Effect.void,
        removeVcsRefs: () => Effect.void,
        clearVcsRefs: () => Effect.void,
        clear: () => Effect.void,
      });

      yield* Effect.scoped(
        Effect.gen(function* () {
          const state = yield* EnvironmentServers.makeEnvironmentServerConfigState({}).pipe(
            Effect.provideService(EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
            Effect.provideService(Persistence.EnvironmentCacheStore, cache),
          );
          expect(Option.getOrThrow(yield* SubscriptionRef.get(state)).config).toEqual({
            ...CONFIG,
            providers: [provider],
          });

          const providers: ServerConfig["providers"] = credited(222);
          yield* Queue.offer(events, {
            version: 1,
            type: "providerStatuses",
            payload: { providers },
          });
          const projected = yield* SubscriptionRef.changes(state).pipe(
            Stream.filter((value) =>
              Option.match(value, {
                onNone: () => false,
                onSome: (projection) => projection.latestEvent.type === "providerStatuses",
              }),
            ),
            Stream.runHead,
          );
          expect(Option.getOrThrow(Option.getOrThrow(projected)).config.providers).toEqual(
            providers,
          );
        }),
      );

      expect((yield* Queue.take(savedConfigs)).providers).toEqual([provider]);
    }),
  );
});

it.effect("reads scheduled task runs afresh after the page is closed and reopened", () =>
  Effect.gen(function* () {
    let reads = 0;
    let run: ScheduledTaskRunRecord = {
      id: "scheduled-run",
      startedAt: "2026-11-24T08:00:00.000Z",
      endedAt: null,
      status: "running",
      thread: null,
      summary: null,
    };
    const client = {
      [SCHEDULED_TASK_RUNS_WS_METHODS.list]: () =>
        Effect.promise(async () => {
          reads++;
          return { runs: [run] };
        }),
      [WS_METHODS.scheduledTasksSubscribe]: () => Stream.never,
    } as unknown as WsRpcProtocolClient;
    const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
      target: TARGET,
      state: yield* SubscriptionRef.make<SupervisorConnectionState>({
        ...AVAILABLE_CONNECTION_STATE,
        phase: "connected",
      }),
      session: yield* SubscriptionRef.make(Option.some(session(client))),
      prepared: yield* SubscriptionRef.make(Option.none<PreparedConnection>()),
      connect: Effect.void,
      disconnect: Effect.void,
      retryNow: Effect.void,
    });
    const environments = EnvironmentRegistry.EnvironmentRegistry.of({
      run: (_id, effect) =>
        Effect.provideService(effect, EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
      followStream: (_id, stream) =>
        Stream.provideService(stream, EnvironmentSupervisor.EnvironmentSupervisor, supervisor),
    } as EnvironmentRegistry.EnvironmentRegistry["Service"]);
    const runtime = Atom.runtime(
      Layer.mergeAll(
        Layer.succeed(EnvironmentRegistry.EnvironmentRegistry, environments),
        Layer.succeed(
          Persistence.EnvironmentCacheStore,
          {} as Persistence.EnvironmentCacheStore["Service"],
        ),
        // Scheduled-task runs never read the server config.
        Layer.succeed(
          EnvironmentServers.EnvironmentServers,
          {} as EnvironmentServers.EnvironmentServers["Service"],
        ),
      ),
    );
    const atoms = createServerEnvironmentAtoms(runtime, {
      initialConfigValueAtom: () => Atom.make(CONFIG),
    });
    const registry = yield* Effect.acquireRelease(Effect.sync(AtomRegistry.make), (registry) =>
      Effect.sync(() => registry.dispose()),
    );
    const runs = atoms.scheduledTaskRuns({
      environmentId: TARGET.environmentId,
      input: { id: ScheduledTaskId.make("task:daily") },
    });
    const read = AtomRegistry.getResult(registry, runs, { suspendOnWaiting: true });
    const afterScheduledTasks = Effect.callback<void>((resume) => {
      registry.schedulerAsync.makeDispatcher().scheduleTask(() => resume(Effect.void), 0);
    });

    const closeBadge = registry.mount(runs);
    const closePanel = registry.mount(runs);
    expect((yield* read).runs).toEqual([run]);
    expect(reads).toBe(1);
    closeBadge();
    closePanel();
    yield* afterScheduledTasks;

    run = { ...run, status: "succeeded", endedAt: "2026-11-24T08:00:10.000Z" };
    registry.mount(runs);
    yield* afterScheduledTasks;
    expect((yield* read).runs).toEqual([run]);
    expect(reads).toBe(2);
  }),
);
