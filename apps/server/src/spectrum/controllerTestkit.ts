import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Config from "../config.ts";
import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import { CommandId, EventId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as CommandReceipts from "../orchestration-v2/CommandReceiptStore.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import type { ProviderAdapter } from "@t3tools/provider-core/server/ProviderAdapter";
import * as Adapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Harness from "../../testkit/ProviderReplayHarness.ts";
import * as Database from "../persistence/Sqlite.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import { buildUnavailableProviderSnapshot } from "../provider/unavailableProviderSnapshot.ts";
import * as Settings from "../serverSettings.ts";
import * as RecoveryStore from "../prism/RecoveryStore.ts";
import * as Prism from "../prism/PrismService.ts";
import * as Launch from "./LaunchService.ts";
import { ensureSpectrumSchema } from "./store.ts";
import { makeThread, NOW } from "./testFixtures.ts";

const instanceId = ProviderInstanceId.make("codex");
const selection = { instanceId, model: "test-model" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process runs in this test"),
} satisfies ProviderAdapter["Service"];
/** A second launchable instance, for slot fallbacks. */
export const spareInstanceId = ProviderInstanceId.make("codex-spare");
const adapters = Adapters.layerFromAdapters([adapter, { ...adapter, instanceId: spareInstanceId }]);
const database = Database.layerMemory;
const registry = Layer.mock(Providers.ProviderRegistry)({
  getProviders: Effect.map(
    buildUnavailableProviderSnapshot({ driverKind: "codex", instanceId, reason: "fixture" }),
    (p) =>
      [instanceId, spareInstanceId].map((id) => ({
        ...p,
        instanceId: id,
        enabled: true,
        installed: true,
        status: "ready" as const,
        availability: "available" as const,
        models: [{ slug: "test-model", name: "Test", isCustom: false, capabilities: null }],
      })),
  ),
});
const prism = Prism.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      database,
      registry,
      Settings.layerTest({
        prismRoles: { reviewer: { models: [selection] } },
      }),
    ),
  ),
);
export const attachmentLayer = Layer.effect(
  Config.ServerConfig,
  Harness.makeReplayServerConfig("spectrum").pipe(Effect.orDie),
).pipe(Layer.provideMerge(NodeServices.layer));
export const base = Layer.mergeAll(
  attachmentLayer,
  Settings.layerTest(),
  Layer.mock(BareLaunch.BareLaunch)({}),
  ProjectStore.layer.pipe(Layer.provide(database)),
  database,
  EventStore.layer.pipe(Layer.provide(database)),
  RecoveryStore.layer.pipe(Layer.provide(database)),
  adapters,
  registry,
  prism,
  CommandReceipts.layer.pipe(Layer.provide(database)),
  Harness.layerWithRegistry({ name: "spectrum-launch" }, adapters, {
    databaseLayer: database,
    runEffectWorker: false,
    // The spare instance is a fallback slot; upstream refuses launches on undeclared instances.
    enableRegistryInstances: true,
  }),
);
export const input = {
  commandId: CommandId.make("register:spectrum"),
  threadId: ThreadId.make("spectrum:launch"),
  callerThreadId: ThreadId.make("caller"),
  callerRunId: null,
  question: "How should we build?",
  mode: "council",
  limit: 2,
  moderator: 1,
  colors: [
    { label: "Blue", selection },
    { label: "Red", role: "reviewer" },
  ],
} satisfies Launch.SpectrumStartRequest;
export const setup = Effect.gen(function* () {
  yield* ensureSpectrumSchema;
  const sink = yield* EventSink.EventSinkV2;
  const caller = {
    ...makeThread(),
    id: input.callerThreadId,
    owner: "alice",
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: input.callerThreadId,
    },
  } as const;
  yield* sink.write({
    events: [
      {
        id: EventId.make("caller:create"),
        type: "thread.created",
        threadId: caller.id,
        occurredAt: NOW,
        payload: caller,
      },
    ],
  });
  return caller;
});
