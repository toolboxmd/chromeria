import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  NodeId,
  ProjectId,
  ProviderThreadId,
  RunId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderFailure,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ProviderConsumeResetCreditOutcome,
  ServerProviderUsageWindow,
} from "@t3tools/contracts/providerUsageLimits";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import { buildUnavailableProviderSnapshot } from "../provider/unavailableProviderSnapshot.ts";
import * as Settings from "../serverSettings.ts";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import * as Prism from "./PrismService.ts";
import * as ResetRedemptions from "./ResetRedemptions.ts";
import { CodexCreditReads, registerCodexCreditRead } from "./CodexCredits.ts";
import { errorFor, recoveryEvents, recoveryRun, recoveryTestLayer } from "./recovery.testkit.ts";

const limited = recoveryRun.modelSelection;
const spare = { ...limited, instanceId: ProviderInstanceId.make("codex-spare") };
const resetAt = "2026-10-08T12:00:00Z";
const now = DateTime.makeUnsafe("2026-10-08T11:00:00Z");
const projectId = ProjectId.make("project:recovery");
const failure: OrchestrationV2ProviderFailure = {
  class: "usage_limit",
  code: "rate_limit",
  message: "Subscription exhausted",
  retryable: true,
  resetAt,
};

const providerThreadId = ProviderThreadId.make("provider-thread:recovery");

// OpenCode routes each provider/model prefix to its own upstream credentials.
const goModel = "opencode-go/deepseek-v4.1-flash";
const goOtherModel = "opencode-go/other-model";
const localModel = "omlx/Qwen4-35B-A3B-Uncensored-oQ4e-mtp";

const completedLater = (driver: string, model: string) => ({
  instanceId: limited.instanceId,
  status: "completed" as const,
  requestedAt: "2026-10-08T10:20:00Z",
  startedAt: "2026-10-08T10:21:00Z",
  completedAt: "2026-10-08T10:30:00Z",
  driver,
  model,
});

const seed = Effect.fn("capacityTest.seed")(function* (
  observed = failure,
  nodeId = recoveryRun.rootNodeId,
  retired = false,
  driver = "codex",
  model = limited.model,
) {
  const error = errorFor(recoveryRun);
  const run = { ...recoveryRun, providerThreadId, modelSelection: { ...limited, model } };
  const thread: OrchestrationV2DomainEvent = {
    id: EventId.make("capacity:provider-thread"),
    threadId: run.threadId,
    occurredAt: run.requestedAt,
    type: "provider-thread.updated",
    payload: {
      id: providerThreadId,
      driver: ProviderDriverKind.make(driver),
      providerInstanceId: run.providerInstanceId!,
      providerSessionId: null,
      appThreadId: run.threadId,
      ownerNodeId: null,
      nativeThreadRef: null,
      nativeConversationHeadRef: null,
      status: "idle",
      firstRunOrdinal: 1,
      lastRunOrdinal: 1,
      handoffIds: [],
      forkedFrom: null,
      pendingBackgroundTasks: [],
      contextUsage: null,
      nativeMetadata: null,
      goal: null,
      createdAt: run.requestedAt,
      updatedAt: run.requestedAt,
    },
  };
  yield* (yield* EventSink.EventSinkV2).commitCommand({
    commandId: CommandId.make("capacity:seed"),
    commandType: "fixture",
    threadId: recoveryRun.threadId,
    acceptedAt: recoveryRun.requestedAt,
    events: [...recoveryEvents(run), thread].map((event) =>
      event.type === "turn-item.updated"
        ? { ...event, payload: { ...error, nodeId, failure: observed } }
        : event.type === "thread.created" && retired
          ? {
              ...event,
              payload: {
                ...event.payload,
                settledOverride: "settled",
                modelSelection: spare,
                providerInstanceId: spare.instanceId,
              },
            }
          : event,
    ),
    effects: [],
  });
  yield* TestClock.setTime(DateTime.toEpochMillis(now));
});

type UsageWindow = Pick<ServerProviderUsageWindow, "id" | "label" | "usedPercent"> &
  Partial<ServerProviderUsageWindow>;

const dependencies = (
  staleWindow = false,
  candidates = [limited, spare],
  window: UsageWindow | ReadonlyArray<UsageWindow> = {
    id: "session",
    label: "Session",
    usedPercent: 10,
  },
  driverKind = "codex",
  /** What a new usage check reads for every window; by default the check fails. */
  readUsedPercent?: number | (() => number | undefined),
) => {
  let read: number | undefined;
  return Layer.mergeAll(
    recoveryTestLayer,
    Settings.layerTest({
      autoResumeLimitedThreads: false,
      prismRoles: {
        worker: { lanes: { hard: candidates } },
        "computer-use": {
          models: candidates.map((candidate) => ({ ...candidate, model: "small" })),
        },
      },
    }),
    Layer.mock(Providers.ProviderRegistry)({
      refreshUsageLimits: () =>
        Effect.sync(() => {
          read = typeof readUsedPercent === "function" ? readUsedPercent() : readUsedPercent;
        }),
      getProviders: Effect.map(
        buildUnavailableProviderSnapshot({
          driverKind: ProviderDriverKind.make(driverKind),
          instanceId: limited.instanceId,
          reason: "fixture",
        }),
        (p) =>
          [limited, spare].map((selection) => ({
            ...p,
            instanceId: selection.instanceId,
            enabled: true,
            availability: "available" as const,
            models: ["fixed", "small", goModel, goOtherModel, localModel].map((slug) => ({
              slug,
              name: slug,
              isCustom: false,
              capabilities: null,
            })),
            ...(staleWindow
              ? {
                  usageLimits: {
                    checkedAt: read === undefined ? "2026-10-08T10:00:00Z" : "2026-10-08T11:30:00Z",
                    windows: [window].flat().map((shown) => ({
                      kind: "session" as const,
                      resetsAt: resetAt,
                      ...shown,
                      ...(read === undefined || selection === spare ? {} : { usedPercent: read }),
                    })),
                  },
                }
              : {}),
          })),
      ),
    }),
  );
};

const withRedemptions = (deps: ReturnType<typeof dependencies>) =>
  Layer.mergeAll(
    deps,
    Prism.layer.pipe(Layer.provide(deps)),
    ResetRedemptions.layer.pipe(Layer.provide(deps)),
  );

/** A reset redeemed on `instanceId` through `driver`, its clock at `at`, with the provider's `outcome`. */
const redeemAt = Effect.fn("capacityTest.redeemAt")(function* (
  instanceId: ProviderInstanceId,
  at: string,
  outcome: ProviderConsumeResetCreditOutcome = "reset",
  driver = "codex",
) {
  yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(at)));
  yield* (yield* ResetRedemptions.ResetRedemptions).redeem(
    { instanceId, driver: ProviderDriverKind.make(driver) },
    Effect.succeed(outcome),
  );
  yield* TestClock.setTime(DateTime.toEpochMillis(now));
});

const voided = Effect.flatMap(
  SqlClient.SqlClient,
  (sql) =>
    sql<{
      readonly turn_item_id: string;
    }>`SELECT turn_item_id FROM fork_prism_reset_voided_failures`,
);

const resolve = (role: "worker" | "computer-use" = "worker") =>
  Effect.flatMap(Prism.PrismService, (prism) =>
    prism.resolve({ projectId, role, lane: role === "worker" ? "hard" : undefined }),
  );

/** The limited instance told of a reset redeemed elsewhere; `refresh` stands in for its usage read. */
const clearRedeemed = (refresh: Effect.Effect<void>, readFailed = false) =>
  Effect.gen(function* () {
    const redemptions = yield* ResetRedemptions.ResetRedemptions;
    const providers = yield* Providers.ProviderRegistry;
    return yield* redemptions.clearRedeemed(
      { instanceId: limited.instanceId, driver: ProviderDriverKind.make("codex") },
      {
        refreshUsage: () => refresh,
        getSnapshot: providers.getProviders.pipe(
          Effect.map((all) => {
            const provider = all.find((p) => p.instanceId === limited.instanceId)!;
            return readFailed && provider.usageLimits
              ? {
                  ...provider,
                  usageLimits: { ...provider.usageLimits, unavailable: { reason: "probeFailed" } },
                }
              : provider;
          }),
        ),
      },
    );
  });

describe("Prism capacity from durable run failures", () => {
  it.effect("skips a Grok 402 until a later billing probe shows subscription headroom", () => {
    let used: number | undefined;
    const deps = dependencies(
      true,
      [limited, spare],
      {
        id: "subscription",
        label: "Subscription",
        usedPercent: 10,
      },
      "grok",
      () => used,
    );
    return Effect.gen(function* () {
      yield* seed(
        {
          class: "provider_error",
          code: "-32603",
          message: "API error (status 402 Payment Required): Grok Build usage balance exhausted",
          retryable: null,
        },
        recoveryRun.rootNodeId,
        false,
        "grok",
      );
      assert.deepStrictEqual((yield* resolve()).modelSelection, spare);
      used = 100;
      assert.deepStrictEqual((yield* resolve()).modelSelection, spare);
      used = 25;
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect.each([false, true])(
    "skips known limits across new role calls (stale windows: %s)",
    (stale) => {
      const deps = dependencies(stale);
      return Effect.gen(function* () {
        yield* seed();
        for (const role of ["worker", "computer-use", "worker"] as const) {
          assert.deepStrictEqual((yield* resolve(role)).modelSelection, {
            ...spare,
            model: role === "computer-use" ? "small" : "fixed",
          });
        }
      }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
    },
  );

  it.effect(
    "retains the executing instance's limit after retirement and a thread Color change",
    () => {
      const deps = dependencies();
      return Effect.gen(function* () {
        yield* seed(failure, recoveryRun.rootNodeId, true);
        assert.deepStrictEqual((yield* resolve()).modelSelection, spare);
      }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
    },
  );

  const seedExtraFailure = Effect.fn("capacityTest.seedExtraFailure")(function* (input: {
    readonly runId: string;
    readonly failedAt: string;
    readonly resetAt: string;
    readonly ordinal: number;
  }) {
    const at = DateTime.makeUnsafe(input.failedAt);
    const run = {
      ...recoveryRun,
      id: RunId.make(input.runId),
      ordinal: input.ordinal,
      providerThreadId,
      requestedAt: at,
      startedAt: at,
      completedAt: at,
    };
    const error = {
      ...(errorFor(run) as Extract<OrchestrationV2TurnItem, { type: "error" }>),
      updatedAt: at,
      failure: { ...failure, resetAt: input.resetAt },
    };
    yield* (yield* EventSink.EventSinkV2).commitCommand({
      commandId: CommandId.make(`capacity:extra:${input.runId}`),
      commandType: "fixture",
      threadId: run.threadId,
      acceptedAt: at,
      events: [
        {
          id: EventId.make(`capacity:run:${input.runId}`),
          threadId: run.threadId,
          occurredAt: at,
          type: "run.created",
          payload: run,
        },
        {
          id: EventId.make(`capacity:error:${input.runId}`),
          threadId: run.threadId,
          occurredAt: at,
          type: "turn-item.updated",
          payload: error,
        },
      ],
      effects: [],
    });
  });

  it.effect(
    "holds Codex credits for an hour after a failure, then checks again and bounds retries",
    () => {
      const spentWeekly = {
        id: "secondary",
        kind: "weekly" as const,
        label: "Weekly",
        usedPercent: 100,
        windowDurationMins: 10_080,
      };
      const deps = dependencies(true, [limited], spentWeekly);
      let reads = 0;
      return Effect.gen(function* () {
        yield* seed();
        yield* registerCodexCreditRead(
          limited.instanceId,
          Effect.sync(() => {
            reads++;
            return {
              route: "native" as const,
              rateLimits: { credits: { hasCredits: true, unlimited: false } },
            };
          }),
        );
        const before = yield* Effect.flip(resolve());
        assert.strictEqual(
          before.message,
          "No eligible model with usage headroom for this Prism role and lane. Skipped: " +
            "codex/fixed: Weekly usage window is exhausted until 2026-10-08T12:00:00Z; " +
            "credits cannot cover it: run run:original hit a usage limit at 2026-10-08T10:01:00.000Z, " +
            "blocking credit checks until 2026-10-08T11:01:00.000Z.",
        );
        assert.strictEqual(reads, 0);

        yield* TestClock.setTime(
          DateTime.toEpochMillis(DateTime.makeUnsafe("2026-10-08T11:00:59.999Z")),
        );
        assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
        assert.strictEqual(reads, 0);

        yield* TestClock.setTime(
          DateTime.toEpochMillis(DateTime.makeUnsafe("2026-10-08T11:01:00.000Z")),
        );
        assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
        assert.strictEqual(reads, 1);
        assert.deepStrictEqual(yield* voided, []);

        // A retry that hits the limit again restarts the cooldown and stops further reads.
        yield* seedExtraFailure({
          runId: "run:retry",
          failedAt: "2026-10-08T11:02:00Z",
          resetAt: "2026-10-08T14:00:00Z",
          ordinal: 2,
        });
        yield* TestClock.setTime(
          DateTime.toEpochMillis(DateTime.makeUnsafe("2026-10-08T11:03:00Z")),
        );
        const afterRetry = yield* Effect.flip(resolve());
        assert.strictEqual(
          afterRetry.message,
          "No eligible model with usage headroom for this Prism role and lane. Skipped: " +
            "codex/fixed: Weekly usage window is exhausted until 2026-10-08T12:00:00Z; " +
            "credits cannot cover it: run run:retry hit a usage limit at 2026-10-08T11:02:00.000Z, " +
            "blocking credit checks until 2026-10-08T12:02:00.000Z.",
        );
        assert.strictEqual(reads, 1);
      }).pipe(
        Effect.scoped,
        Effect.provideService(CodexCreditReads, new Map()),
        Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))),
      );
    },
  );

  it.effect.each([
    {
      case: "names the earlier reset time when it arrives before the hour ends",
      observed: { ...failure, resetAt: "2026-10-08T10:30:00Z" },
      at: "2026-10-08T10:15:00Z",
      staleWindow: true,
      expected:
        "codex/fixed: Weekly usage window is exhausted until 2026-10-08T12:00:00Z; " +
        "credits cannot cover it: run run:original hit a usage limit at 2026-10-08T10:01:00.000Z, " +
        "blocking credit checks until 2026-10-08T10:30:00Z.",
    },
    {
      case: "keeps the failure that blocks credits longest when a newer failure expires sooner",
      observed: { ...failure, resetAt: "2026-10-08T14:00:00Z" },
      extra: {
        runId: "run:short",
        failedAt: "2026-10-08T10:10:00Z",
        resetAt: "2026-10-08T10:20:00Z",
        ordinal: 2,
      },
      at: "2026-10-08T10:15:00Z",
      staleWindow: true,
      expected:
        "codex/fixed: Weekly usage window is exhausted until 2026-10-08T12:00:00Z; " +
        "credits cannot cover it: run run:original hit a usage limit at 2026-10-08T10:01:00.000Z, " +
        "blocking credit checks until 2026-10-08T11:01:00.000Z.",
    },
    {
      case: "holds the block when the clock steps back before the failure",
      observed: failure,
      at: "2026-10-08T09:50:00Z",
      staleWindow: true,
      expected:
        "codex/fixed: Weekly usage window is exhausted until 2026-10-08T12:00:00Z; " +
        "credits cannot cover it: run run:original hit a usage limit at 2026-10-08T10:01:00.000Z, " +
        "blocking credit checks until 2026-10-08T11:01:00.000Z.",
    },
    {
      case: "checks credits after an hour even without a usage snapshot",
      observed: failure,
      at: "2026-10-08T11:01:00Z",
      staleWindow: false,
      admitted: true,
    },
  ])("$case", ({ observed, extra, at, staleWindow, expected, admitted }) => {
    const spentWeekly = {
      id: "secondary",
      kind: "weekly" as const,
      label: "Weekly",
      usedPercent: 100,
      windowDurationMins: 10_080,
    };
    const deps = dependencies(staleWindow, [limited], spentWeekly);
    let reads = 0;
    return Effect.gen(function* () {
      yield* seed(observed);
      if (extra) yield* seedExtraFailure(extra);
      yield* registerCodexCreditRead(
        limited.instanceId,
        Effect.sync(() => {
          reads++;
          return {
            route: "native" as const,
            rateLimits: { credits: { hasCredits: true, unlimited: false } },
          };
        }),
      );
      yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(at)));
      if (admitted) {
        assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
        assert.strictEqual(reads, 1);
      } else {
        const error = yield* Effect.flip(resolve());
        assert.strictEqual(
          error.message,
          `No eligible model with usage headroom for this Prism role and lane. Skipped: ${expected}`,
        );
        assert.strictEqual(reads, 0);
      }
    }).pipe(
      Effect.scoped,
      Effect.provideService(CodexCreditReads, new Map()),
      Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))),
    );
  });

  it.effect("does not escape configured candidates when all are exhausted", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed();
      const result = yield* Effect.flip(resolve());
      assert.strictEqual(result.code, "provider_unavailable");
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect("keeps explicit Colors and releases only the limited instance at expiry", () => {
    const deps = dependencies();
    return Effect.gen(function* () {
      yield* seed();
      const prism = yield* Prism.PrismService;
      const explicit = yield* prism.resolve({
        projectId,
        role: "worker",
        explicit: limited,
      });
      assert.deepStrictEqual(explicit.modelSelection, limited);
      assert.deepStrictEqual((yield* resolve()).modelSelection, spare);
      yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(resetAt)));
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect.each([
    { ...failure, resetAt: null },
    { ...failure, resetAt: "invalid" },
    { ...failure, resetAt: "2026-10-08T09:00:00Z" },
    { ...failure, class: "provider_error" as const },
  ])("does not invent an unexpired limit for %j", (observed) => {
    const deps = dependencies();
    return Effect.gen(function* () {
      yield* seed(observed);
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect("ignores nested errors that are not the executing run's root failure", () => {
    const deps = dependencies();
    return Effect.gen(function* () {
      yield* seed(failure, NodeId.make("nested"));
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect("uses the latest root failure rather than an earlier quota error", () => {
    const deps = dependencies();
    return Effect.gen(function* () {
      yield* seed();
      const later = { ...errorFor(recoveryRun), id: TurnItemId.make("later-error"), ordinal: 2 };
      yield* (yield* EventSink.EventSinkV2).commitCommand({
        commandId: CommandId.make("capacity:later-error"),
        commandType: "fixture",
        threadId: recoveryRun.threadId,
        acceptedAt: now,
        events: [
          {
            id: EventId.make("capacity:later-error"),
            threadId: recoveryRun.threadId,
            occurredAt: now,
            type: "turn-item.updated",
            payload: later,
          },
        ],
        effects: [],
      });
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });
  // The failure is at 10:01 on 8 October; a week or five hours before its reset lies before that.
  const weekly = { id: "primary", label: "Weekly", usedPercent: 2, windowDurationMins: 10_080 };
  const session = { id: "session", label: "Session", usedPercent: 2, windowDurationMins: 300 };
  it.effect.each([
    {
      case: "releases a limit whose weekly window restarted after the failure",
      windows: [{ ...weekly, resetsAt: "2026-10-15T10:30:00Z" }],
      released: true,
    },
    {
      case: "releases a limit when a restarted weekly window has an unstarted sibling bucket",
      windows: [
        { ...weekly, resetsAt: "2026-10-15T10:30:00Z" },
        { ...weekly, id: "untouched", usedPercent: 0, resetsAt: undefined, unstarted: true },
      ],
      released: true,
    },
    {
      case: "holds a limit when a sparse session restart leaves a resetless zero weekly bucket",
      windows: [
        { ...weekly, usedPercent: 0, resetsAt: undefined },
        { ...session, resetsAt: "2026-10-08T15:30:00Z" },
      ],
      released: false,
    },
    {
      case: "holds a limit when a sibling weekly bucket has usage but no reset time",
      windows: [
        { ...weekly, resetsAt: "2026-10-15T10:30:00Z" },
        {
          ...weekly,
          id: "active-without-reset",
          usedPercent: 5,
          resetsAt: undefined,
          unstarted: true,
        },
      ],
      released: false,
    },
    {
      case: "holds a limit when only unstarted buckets have no reset time",
      windows: [
        { ...weekly, id: "untouched", usedPercent: 0, resetsAt: undefined, unstarted: true },
      ],
      released: false,
    },
    {
      case: "holds a limit whose weekly window still runs",
      windows: [weekly],
      released: false,
    },
    {
      case: "holds a limit the weekly window may have set when only the session restarted",
      windows: [weekly, { ...session, resetsAt: "2026-10-08T15:30:00Z" }],
      released: false,
    },
    {
      case: "holds a limit beyond the reach of the only restarted window",
      windows: [{ ...session, resetsAt: "2026-10-08T15:30:00Z" }],
      resetAt: "2026-10-11T12:00:00Z",
      released: false,
    },
  ])("$case", ({ windows, released, ...observed }) => {
    const deps = dependencies(true, [limited], windows);
    return Effect.gen(function* () {
      yield* seed({ ...failure, ...observed });
      const result = yield* Effect.result(resolve());
      assert.strictEqual(result._tag, released ? "Success" : "Failure");
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  // Claude refills a window without moving its reset time. Its CLI may answer with usage up to an
  // hour old, so a reading proves a refill only for a failure older than that (10:01 here).
  it.effect.each([
    { case: "releases a limit whose window a check shows refilled", used: 0, released: true },
    { case: "holds a limit whose window a check shows spent", used: 100, released: false },
    { case: "holds a limit when the usage check fails", used: undefined, released: false },
    {
      case: "holds a limit whose room may be a reading from before the failure",
      used: 99,
      at: "2026-10-08T11:00:30Z",
      released: false,
    },
  ])("$case", ({ used, released, at = "2026-10-08T11:01:30Z" }) => {
    const deps = dependencies(true, [limited], weekly, "codex", used);
    return Effect.gen(function* () {
      yield* seed();
      yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe(at)));
      const result = yield* Effect.result(resolve());
      assert.strictEqual(result._tag, released ? "Success" : "Failure");
      assert.lengthOf(yield* voided, released ? 1 : 0);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect("a reset redeemed after a failure voids it on that instance only", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed();
      yield* redeemAt(spare.instanceId, "2026-10-08T10:30:00Z");
      assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
      yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z");
      assert.deepStrictEqual(yield* voided, [{ turn_item_id: errorFor(recoveryRun).id }]);
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  // A redemption voids only the failures that existed when it started, whatever the clocks say.
  it.effect.each([
    { case: "with the clock stepped back", at: "2026-10-08T10:30:00Z" },
    { case: "on an ordinary clock", at: "2026-10-08T10:00:30Z" },
  ])("keeps a failure recorded after a reset redeemed $case", ({ at }) => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* redeemAt(limited.instanceId, at);
      yield* seed();
      const result = yield* Effect.flip(resolve());
      assert.strictEqual(
        result.message,
        "No eligible model with usage headroom for this Prism role and lane. Skipped: codex/fixed: run run:original hit a usage limit at 2026-10-08T10:01:00.000Z, blocked until 2026-10-08T12:00:00Z.",
      );
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("keeps a voided failure voided when Codex later rewrites it", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed({ ...failure, resetAt: null });
      // Without a reset time the failure blocks nothing yet; record one so it is in the set.
      const restamp = (at: string) =>
        Effect.gen(function* () {
          const occurredAt = DateTime.makeUnsafe(at);
          yield* (yield* EventSink.EventSinkV2).commitCommand({
            commandId: CommandId.make(`capacity:restamp:${at}`),
            commandType: "fixture",
            threadId: recoveryRun.threadId,
            acceptedAt: occurredAt,
            events: [
              {
                id: EventId.make(`capacity:restamp:${at}`),
                threadId: recoveryRun.threadId,
                occurredAt,
                type: "turn-item.updated",
                payload: {
                  ...(errorFor(recoveryRun) as Extract<OrchestrationV2TurnItem, { type: "error" }>),
                  updatedAt: occurredAt,
                  failure,
                },
              },
            ],
            effects: [],
          });
        });
      yield* restamp("2026-10-08T10:02:00Z");
      yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z");
      // A late rate-limit notification gives the same error a newer timestamp.
      yield* restamp("2026-10-08T10:45:00Z");
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("does not void a failure made by another driver under the same instance id", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed(failure, recoveryRun.rootNodeId, false, "claudeAgent");
      yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z", "reset", "codex");
      assert.deepStrictEqual(yield* voided, []);
      assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
      yield* (yield* SqlClient.SqlClient)`INSERT INTO fork_prism_reset_voided_failures
        VALUES (${errorFor(recoveryRun).id}, ${limited.instanceId}, 'codex', '2026-10-08T10:30:00Z')`;
      assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("keeps a failure recorded while the reset is being confirmed", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(DateTime.makeUnsafe("2026-10-08T10:00:30Z")));
      const redemptions = yield* ResetRedemptions.ResetRedemptions;
      yield* redemptions.redeem(
        { instanceId: limited.instanceId, driver: ProviderDriverKind.make("codex") },
        seed().pipe(Effect.as("reset" as const)),
      );
      assert.deepStrictEqual(yield* voided, []);
      assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect.each(["nothingToReset", "noCredit", "alreadyRedeemed"] as const)(
    "records nothing for a %s outcome",
    (outcome) => {
      const deps = dependencies(false, [limited]);
      return Effect.gen(function* () {
        yield* seed();
        yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z", outcome);
        assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
        assert.deepStrictEqual(yield* voided, []);
      }).pipe(Effect.provide(withRedemptions(deps)));
    },
  );

  it.effect("still skips a voided provider whose usage window is exhausted", () => {
    const deps = dependencies(true, [limited], {
      id: "session",
      label: "Session",
      usedPercent: 100,
    });
    return Effect.gen(function* () {
      yield* seed();
      yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z");
      const result = yield* Effect.flip(resolve());
      assert.strictEqual(
        result.message,
        "No eligible model with usage headroom for this Prism role and lane. Skipped: codex/fixed: Session usage window is exhausted until 2026-10-08T12:00:00Z.",
      );
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("skips Cursor when only its Overall window is exhausted", () => {
    const deps = dependencies(
      true,
      [limited],
      { id: "totalPercentUsed", label: "Overall", usedPercent: 100 },
      "cursor",
    );
    return Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(now));
      const result = yield* Effect.flip(resolve());
      assert.strictEqual(
        result.message,
        "No eligible model with usage headroom for this Prism role and lane. Skipped: codex/fixed: Overall usage window is exhausted until 2026-10-08T12:00:00Z.",
      );
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("keeps a recorded reset across a fresh service on the same database", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed();
      // A restart builds the service again over the same database.
      const database = Layer.succeed(SqlClient.SqlClient, yield* SqlClient.SqlClient);
      const restarted = () => Layer.fresh(ResetRedemptions.layer.pipe(Layer.provide(database)));
      yield* redeemAt(limited.instanceId, "2026-10-08T10:30:00Z").pipe(Effect.provide(restarted()));
      yield* Effect.provide(Effect.void, restarted());
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect(
    "a reset redeemed elsewhere refreshes usage, then voids what blocks the instance",
    () => {
      const window = { id: "session", label: "Session", usedPercent: 100 };
      const deps = dependencies(true, [limited], window);
      return Effect.gen(function* () {
        yield* seed();
        const sql = yield* SqlClient.SqlClient;
        let voidedAtRefresh: ReadonlyArray<unknown> | undefined;
        const refresh = Effect.gen(function* () {
          voidedAtRefresh = yield* voided;
          window.usedPercent = 10;
        }).pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.orDie);
        assert.deepStrictEqual(yield* clearRedeemed(refresh), { voided: 1, usage: "headroom" });
        assert.deepStrictEqual(voidedAtRefresh, []);
        assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
        assert.deepStrictEqual(yield* clearRedeemed(refresh), { voided: 0, usage: "headroom" });
        assert.deepStrictEqual(yield* voided, [{ turn_item_id: errorFor(recoveryRun).id }]);
        assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
      }).pipe(Effect.provide(withRedemptions(deps)));
    },
  );

  it.effect("finishes a reset redeemed elsewhere after the caller stops waiting", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed();
      const refreshing = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const refresh = Deferred.succeed(refreshing, undefined).pipe(
        Effect.andThen(Deferred.await(release)),
      );
      const clearing = yield* clearRedeemed(refresh).pipe(Effect.forkChild);
      yield* Deferred.await(refreshing);
      // Starts at once, so the interrupt is sent before the slow refresh ends.
      const caller = yield* Fiber.interrupt(clearing).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(caller);
      assert.deepStrictEqual(yield* voided, [{ turn_item_id: errorFor(recoveryRun).id }]);
      assert.deepStrictEqual((yield* resolve()).modelSelection, limited);
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect.each([
    { case: "the fresh read is still exhausted", readFailed: false, usage: "exhausted" },
    { case: "the read failed and kept the old window", readFailed: true, usage: "unread" },
  ] as const)("reports and keeps skipping when $case", ({ readFailed, usage }) => {
    const deps = dependencies(true, [limited], {
      id: "session",
      label: "Session",
      usedPercent: 100,
    });
    return Effect.gen(function* () {
      yield* seed();
      assert.deepStrictEqual(yield* clearRedeemed(Effect.void, readFailed), { voided: 1, usage });
      assert.strictEqual(
        (yield* Effect.flip(resolve())).message,
        "No eligible model with usage headroom for this Prism role and lane. Skipped: codex/fixed: Session usage window is exhausted until 2026-10-08T12:00:00Z.",
      );
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect("keeps the block and the reset's success when the record cannot be written", () => {
    const deps = dependencies(false, [limited]);
    return Effect.gen(function* () {
      yield* seed();
      const sql = yield* SqlClient.SqlClient;
      // Readable, but without the column the insert writes.
      yield* sql`DROP TABLE fork_prism_reset_voided_failures`;
      yield* sql`CREATE TABLE fork_prism_reset_voided_failures
        (turn_item_id TEXT, provider_instance_id TEXT, driver TEXT)`;
      const outcome = yield* (yield* ResetRedemptions.ResetRedemptions).redeem(
        { instanceId: limited.instanceId, driver: ProviderDriverKind.make("codex") },
        Effect.succeed("reset" as const),
      );
      assert.strictEqual(outcome, "reset");
      assert.deepStrictEqual(yield* voided, []);
      assert.strictEqual((yield* Effect.flip(resolve())).code, "provider_unavailable");
    }).pipe(Effect.provide(withRedemptions(deps)));
  });

  it.effect.each([
    {
      case: "voids a far-reset usage block once a later run on the same instance completes",
      later: {
        instanceId: limited.instanceId,
        status: "completed" as const,
        requestedAt: "2026-10-08T10:20:00Z",
        startedAt: "2026-10-08T10:21:00Z",
        completedAt: "2026-10-08T10:30:00Z",
        driver: "codex",
      },
      expected: limited,
    },
    {
      case: "does not void the block for an overlapping run that started before the failure and completed after it",
      later: {
        instanceId: limited.instanceId,
        status: "completed" as const,
        requestedAt: "2026-10-08T09:50:00Z",
        startedAt: "2026-10-08T09:50:00Z",
        completedAt: "2026-10-08T10:30:00Z",
        driver: "codex",
      },
      expected: spare,
    },
    {
      case: "still skips when no later run completed on that instance",
      later: undefined,
      expected: spare,
    },
    {
      case: "does not void the block for an earlier completed run",
      later: {
        instanceId: limited.instanceId,
        status: "completed" as const,
        requestedAt: "2026-10-08T09:45:00Z",
        startedAt: "2026-10-08T09:45:00Z",
        completedAt: "2026-10-08T09:50:00Z",
        driver: "codex",
      },
      expected: spare,
    },
    {
      case: "does not void the block for a later completed run on another instance",
      later: {
        instanceId: spare.instanceId,
        status: "completed" as const,
        requestedAt: "2026-10-08T10:20:00Z",
        startedAt: "2026-10-08T10:21:00Z",
        completedAt: "2026-10-08T10:30:00Z",
        driver: "codex",
      },
      expected: spare,
    },
    {
      case: "does not void the block for a later non-completed run on the same instance",
      later: {
        instanceId: limited.instanceId,
        status: "interrupted" as const,
        requestedAt: "2026-10-08T10:20:00Z",
        startedAt: "2026-10-08T10:21:00Z",
        completedAt: "2026-10-08T10:30:00Z",
        driver: "codex",
      },
      expected: spare,
    },
    {
      case: "does not void the block for a later completed run under another driver",
      later: {
        instanceId: limited.instanceId,
        status: "completed" as const,
        requestedAt: "2026-10-08T10:20:00Z",
        startedAt: "2026-10-08T10:21:00Z",
        completedAt: "2026-10-08T10:30:00Z",
        driver: "claudeAgent",
      },
      expected: spare,
    },
    ...[
      {
        case: "does not block another OpenCode upstream",
        failed: goModel,
        candidate: localModel,
        admitted: true,
      },
      {
        case: "blocks another model on the same OpenCode upstream",
        failed: goModel,
        candidate: goOtherModel,
        admitted: false,
      },
      {
        case: "keeps the block after another OpenCode upstream completes",
        failed: goModel,
        candidate: goModel,
        later: completedLater("opencode", localModel),
        admitted: false,
      },
      {
        case: "voids the block after the same OpenCode upstream completes",
        failed: goModel,
        candidate: goModel,
        later: completedLater("opencode", goOtherModel),
        admitted: true,
      },
      {
        case: "blocks every OpenCode upstream for a failure recorded without a prefix",
        failed: limited.model,
        candidate: localModel,
        admitted: false,
      },
      {
        case: "voids a prefixless OpenCode failure after any completed run",
        failed: limited.model,
        candidate: goModel,
        later: completedLater("opencode", localModel),
        admitted: true,
      },
      ...["codex", "claudeAgent"].flatMap((driver) => [
        {
          case: `blocks the whole ${driver} instance across model prefixes`,
          driver,
          failed: goModel,
          candidate: localModel,
          admitted: false,
        },
        {
          case: `voids a ${driver} block after a completed run under another model prefix`,
          driver,
          failed: goModel,
          candidate: goModel,
          later: completedLater(driver, localModel),
          admitted: true,
        },
      ]),
    ].map(({ admitted, ...row }) => ({
      driver: "opencode",
      later: undefined,
      ...row,
      expected: admitted ? { ...limited, model: row.candidate } : spare,
    })),
  ])("$case", (row) => {
    const { later, expected } = row;
    const driver = "driver" in row ? row.driver : "codex";
    const failed = "failed" in row ? row.failed : limited.model;
    const candidate = "candidate" in row ? row.candidate : limited.model;
    const deps = dependencies(false, [{ ...limited, model: candidate }, spare], undefined, driver);
    return Effect.gen(function* () {
      yield* seed(
        { ...failure, resetAt: "2026-10-12T19:00:00Z" },
        recoveryRun.rootNodeId,
        false,
        driver,
        failed,
      );
      if (later !== undefined) {
        const requestedAt = DateTime.makeUnsafe(later.requestedAt);
        const startedAt = DateTime.makeUnsafe(later.startedAt);
        const completedAt = DateTime.makeUnsafe(later.completedAt);
        const laterProviderThreadId = ProviderThreadId.make(
          `provider-thread:later:${later.instanceId}:${later.driver}`,
        );
        const run = {
          ...recoveryRun,
          id: RunId.make("run:later"),
          ordinal: 2,
          providerInstanceId: later.instanceId,
          modelSelection: {
            ...limited,
            instanceId: later.instanceId,
            ...("model" in later ? { model: later.model } : {}),
          },
          providerThreadId: laterProviderThreadId,
          status: later.status,
          requestedAt,
          startedAt,
          completedAt,
        };
        yield* (yield* EventSink.EventSinkV2).commitCommand({
          commandId: CommandId.make("capacity:later-run"),
          commandType: "fixture",
          threadId: run.threadId,
          acceptedAt: completedAt,
          events: [
            {
              id: EventId.make("capacity:later-provider-thread"),
              threadId: run.threadId,
              occurredAt: requestedAt,
              type: "provider-thread.updated",
              payload: {
                id: laterProviderThreadId,
                driver: ProviderDriverKind.make(later.driver),
                providerInstanceId: later.instanceId,
                providerSessionId: null,
                appThreadId: run.threadId,
                ownerNodeId: null,
                nativeThreadRef: null,
                nativeConversationHeadRef: null,
                status: "idle",
                firstRunOrdinal: 2,
                lastRunOrdinal: 2,
                handoffIds: [],
                forkedFrom: null,
                pendingBackgroundTasks: [],
                contextUsage: null,
                nativeMetadata: null,
                goal: null,
                createdAt: requestedAt,
                updatedAt: completedAt,
              },
            },
            {
              id: EventId.make("capacity:later-run"),
              threadId: run.threadId,
              occurredAt: completedAt,
              type: "run.created",
              payload: run,
            },
          ],
          effects: [],
        });
      }
      assert.deepStrictEqual((yield* resolve()).modelSelection, expected);
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });

  it.effect.each([
    { candidate: localModel, cleared: 0 },
    { candidate: goOtherModel, cleared: 1 },
  ])(
    "clears a refilled OpenCode limit only for its own upstream ($candidate)",
    ({ candidate, cleared }) => {
      const deps = dependencies(
        true,
        [{ ...limited, model: candidate }, spare],
        undefined,
        "opencode",
        10,
      );
      return Effect.gen(function* () {
        yield* seed(failure, recoveryRun.rootNodeId, false, "opencode", goModel);
        yield* TestClock.setTime(
          DateTime.toEpochMillis(DateTime.makeUnsafe("2026-10-08T11:02:00Z")),
        );
        assert.deepStrictEqual((yield* resolve()).modelSelection, {
          ...limited,
          model: candidate,
        });
        assert.lengthOf(yield* voided, cleared);
      }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
    },
  );

  it.effect("uses the completed-run instance index for the later-success lookup", () => {
    const deps = dependencies();
    return Effect.gen(function* () {
      const statements: Array<readonly [string, ReadonlyArray<unknown>]> = [];
      yield* ResetRedemptions.blockingUsageLimitFailures(now).pipe(
        Effect.provideService(Statement.CurrentTransformer, (statement) => {
          statements.push(statement.compile());
          return Effect.succeed(statement);
        }),
      );
      assert.lengthOf(statements, 1);
      const [query, params] = statements[0]!;
      const sql = yield* SqlClient.SqlClient;
      const plan = (yield* sql.unsafe<{ readonly detail: string }>(
        `EXPLAIN QUERY PLAN ${query}`,
        params,
      )).map((row) => row.detail);
      assert.isTrue(
        plan.some((detail) =>
          detail.includes(
            "SEARCH later USING INDEX fork_prism_completed_runs_instance_started_idx (provider_instance_id=? AND <expr>>?)",
          ),
        ),
        `Expected index seek on later completed runs, got: ${plan.join(" | ")}`,
      );
    }).pipe(Effect.provide(Layer.mergeAll(deps, Prism.layer.pipe(Layer.provide(deps)))));
  });
});
