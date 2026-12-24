import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";

import * as ServerSettings from "../serverSettings.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const threadId = ThreadId.make("thread:effect-worker-fork");
const oldSessionId = ProviderSessionId.make("provider-session:effect-worker-fork:old");
const replacementSessionId = ProviderSessionId.make(
  "provider-session:effect-worker-fork:replacement",
);
const providerThreadId = ProviderThreadId.make("provider-thread:effect-worker-fork");
const providerTurnId = ProviderTurnId.make("provider-turn:effect-worker-fork");
const attemptId = RunAttemptId.make("run-attempt:effect-worker-fork");
const runId = RunId.make("run:effect-worker-fork");

function makeExecutorLayer(input: {
  readonly events: Ref.Ref<ReadonlyArray<string>>;
  readonly interrupt?: ProviderTurnControlService.ProviderTurnControlServiceV2Shape["interrupt"];
  readonly restartInterrupt?: ProviderTurnControlService.ProviderTurnControlServiceV2Shape["interruptAndAwaitTerminal"];
}) {
  const record = (event: string) => Ref.update(input.events, (events) => [...events, event]);
  const baseRuntime = ProviderReplayHarness.layerWithRegistry(
    { name: "effect-worker-fork-executor" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { runEffectWorker: false },
  );
  const decoratedThreads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      return ThreadManagementService.ThreadManagementService.of({
        ...threads,
        dispatch: (command) =>
          record(`dispatch:${command.type}`).pipe(Effect.as({ sequence: 1, storedEvents: [] })),
      });
    }),
  ).pipe(Layer.provide(baseRuntime));
  const overrides = Layer.mergeAll(
    decoratedThreads,
    ServerSettings.layerTest({}),
    Layer.succeed(
      ProviderTurnControlService.ProviderTurnControlServiceV2,
      ProviderTurnControlService.ProviderTurnControlServiceV2.of({
        interrupt: input.interrupt ?? (() => Effect.void),
        steer: () => Effect.void,
        applyModelSelection: () => Effect.void,
        applyThreadTitle: () => Effect.void,
        interruptAndAwaitTerminal: input.restartInterrupt ?? (() => record("interrupt")),
      }),
    ),
    Layer.succeed(
      ProviderTurnStartService.ProviderTurnStartServiceV2,
      ProviderTurnStartService.ProviderTurnStartServiceV2.of({
        failStartingRun: () => Effect.void,
        settleUnstartedRun: () => record("failed-before-start"),
        start: () => record("start"),
      }),
    ),
    Layer.succeed(
      RunFinalizationService.RunFinalizationService,
      RunFinalizationService.RunFinalizationService.of({ finalize: () => Effect.void }),
    ),
    Layer.succeed(
      RuntimeRequestService.RuntimeRequestServiceV2,
      RuntimeRequestService.RuntimeRequestServiceV2.of({ respond: () => Effect.void }),
    ),
    Layer.succeed(
      CheckpointRollbackService.CheckpointRollbackServiceV2,
      CheckpointRollbackService.CheckpointRollbackServiceV2.of({ execute: () => Effect.void }),
    ),
  );
  return Layer.fresh(EffectWorker.layerExecutor).pipe(
    Layer.provide(Layer.merge(baseRuntime, overrides)),
  );
}

function restartEffect(now: DateTime.Utc): EffectOutbox.OrchestrationEffectV2 {
  const timestamp = DateTime.formatIso(now);
  return {
    id: "effect:restart:detach",
    commandId: CommandId.make("command:restart:detach"),
    threadId,
    request: {
      type: "provider-turn.restart",
      providerSessionId: oldSessionId,
      providerThreadId,
      providerTurnId,
      interruptedAttemptId: attemptId,
      runId,
      sessionTransition: { type: "detach" },
    },
    status: "running",
    attemptCount: 1,
    availableAt: timestamp,
    leaseOwner: "test-worker",
    createdAt: timestamp,
    updatedAt: timestamp,
    completedAt: null,
    lastError: null,
  };
}

it.effect("refuses an urgent replacement when native Stop times out", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const events = yield* Ref.make<ReadonlyArray<string>>([]);
    const failure = new ProviderTurnControlService.ProviderTurnControlError({
      threadId,
      operation: "restart",
      providerTurnId,
      cause: new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
        driver: ProviderDriverKind.make("claudeAgent"),
        providerThreadId,
        providerTurnId,
        timeoutMs: 10000,
      }),
    });
    const layer = makeExecutorLayer({ events, restartInterrupt: () => failure });
    yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      const restart = restartEffect(now);
      yield* executor.execute(restart, { willRetry: true }).pipe(Effect.flip);
      assert.deepEqual(yield* Ref.get(events), []);
      const refused = yield* executor.execute(restart, { willRetry: false }).pipe(Effect.flip);
      assert.strictEqual(refused.cause, failure);
      assert.deepEqual(yield* Ref.get(events), ["failed-before-start"]);
    }).pipe(Effect.provide(layer));
  }),
);

it.effect("does not settle work when the captured replacement target rejects Stop", () =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const events = yield* Ref.make<ReadonlyArray<string>>([]);
    const layer = makeExecutorLayer({
      events,
      interrupt: (request) => {
        assert.equal(request.providerSessionId, oldSessionId);
        assert.equal(request.replacementProviderSessionId, replacementSessionId);
        return new ProviderTurnControlService.ProviderTurnControlError({
          threadId,
          operation: "interrupt",
          providerTurnId,
          cause: "Provider turn is not active.",
        });
      },
    });
    const result = yield* Effect.gen(function* () {
      const executor = yield* EffectWorker.OrchestrationEffectExecutorV2;
      return yield* Effect.exit(
        executor.execute({
          ...restartEffect(now),
          request: {
            type: "provider-turn.interrupt",
            providerSessionId: oldSessionId,
            replacementProviderSessionId: replacementSessionId,
            providerThreadId,
            providerTurnId,
          },
        }),
      );
    }).pipe(Effect.provide(layer));
    assert.isTrue(Exit.isFailure(result));
    assert.deepEqual(yield* Ref.get(events), []);
  }),
);
