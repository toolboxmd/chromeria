import { describe, expect, it } from "@effect/vitest";
import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import {
  KEEP_WARM_INTERVAL_MS,
  KEEP_WARM_MAX_AWAY_MS,
  keepWarmPingMessageId,
  type KeepWarmMode,
} from "@t3tools/contracts/threadIdleMode";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import {
  decideKeepWarm,
  makeKeepWarm,
  SCHEDULED_RUN_KEEP_WARM_WINDOW_MS,
  type DelegatingThread,
  type KeepWarmThread,
  type ScheduledWarmThread,
} from "./keepWarm.ts";

const INSTANCE = ProviderInstanceId.make("claudeAgent");
const ID = ThreadId.make("keep-warm-test");
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

const thread = (patch: Partial<KeepWarmThread> = {}): KeepWarmThread => ({
  id: ID,
  providerInstanceId: INSTANCE,
  modelSelection: { instanceId: INSTANCE, model: "claude-haiku-4-5" },
  runtimeMode: "full-access",
  interactionMode: "default",
  status: "completed",
  activeRunId: null,
  latestRunId: RunId.make("run-1"),
  updatedAt: DateTime.makeUnsafe(0),
  archivedAt: null,
  deletedAt: null,
  settledOverride: null,
  pendingRuntimeRequest: null,
  hasActionableProposedPlan: false,
  limitRecovery: null,
  hasPendingRuns: false,
  latestRunAt: iso(0),
  latestRunCompletedAt: iso(0),
  shownRunAt: iso(0),
  latestUserMessageAt: iso(0),
  latestRunPromptId: null,
  latestRunFailureClass: null,
  lastErrorClass: null,
  ...patch,
});
const limitRecovery = (runId: string): KeepWarmThread["limitRecovery"] => ({
  runId: RunId.make(runId),
  resetAt: iso(72 * HOUR),
  autoResume: true,
  snooze: false,
});
const provider = (usedPercent: number, driver = "claudeAgent") =>
  ({
    instanceId: INSTANCE,
    driver: ProviderDriverKind.make(driver),
    enabled: true,
    usageLimits: {
      checkedAt: iso(0),
      windows: [{ id: "session", kind: "session", label: "Session", usedPercent }],
    },
  }) as unknown as ServerProvider;
const warm = (patch: Partial<KeepWarmMode> = {}): KeepWarmMode => ({
  type: "keepWarm",
  enabledAt: iso(0),
  hiddenRequestAt: null,
  stopped: null,
  ...patch,
});
const withMode = (mode: ServerSettings["threadIdleModes"][ThreadId]): ServerSettings => ({
  ...DEFAULT_SERVER_SETTINGS,
  threadIdleModes: { [ID]: mode },
});

/** A sent ping becomes the thread's latest hidden request; the shell still shows it idle. */
const harness = (initial: ServerSettings, initialThread = thread()) =>
  Effect.gen(function* () {
    let settings = initial;
    let providers = [provider(20)];
    let current: KeepWarmThread | undefined = initialThread;
    let delegating: ReadonlyArray<DelegatingThread> = [];
    let scheduled: ReadonlyArray<ScheduledWarmThread> = [];
    let isRetired = false;
    const pings: Array<{ dueMs: number; messageId: string; trigger?: string }> = [];
    const write = (mode: KeepWarmMode | null) => {
      const { [ID]: _removed, ...rest } = settings.threadIdleModes;
      settings = { ...settings, threadIdleModes: mode === null ? rest : { ...rest, [ID]: mode } };
    };
    const runtime = yield* makeKeepWarm({
      settings: Effect.sync(() => settings),
      providers: Effect.sync(() => providers),
      delegating: () => Effect.sync(() => delegating),
      scheduled: () => Effect.sync(() => scheduled),
      retired: () => Effect.sync(() => isRetired),
      thread: () => Effect.sync(() => current),
      end: (_id, mode, reason) =>
        Clock.currentTimeMillis.pipe(
          Effect.map((now) =>
            write(reason === null ? null : { ...mode, stopped: { at: iso(now), reason } }),
          ),
        ),
      record: (_id, _mode, next) => Effect.sync(() => write(next)),
      ping: (_thread, mode, dueMs, trigger) =>
        Clock.currentTimeMillis.pipe(
          Effect.map((now) => {
            const messageId = keepWarmPingMessageId(ID, mode, dueMs);
            pings.push({ dueMs, messageId, ...(trigger === "switch" ? {} : { trigger }) });
            current =
              current === undefined
                ? undefined
                : {
                    ...current,
                    latestRunAt: iso(now),
                    latestRunCompletedAt: iso(now),
                    latestRunPromptId: messageId,
                  };
          }),
        ),
    });
    return {
      ...runtime,
      pings,
      mode: () => settings.threadIdleModes[ID],
      thread: (patch: Partial<KeepWarmThread>) => {
        current = current === undefined ? undefined : { ...current, ...patch };
      },
      providers: (next: ServerProvider[]) => {
        providers = next;
      },
      delegating: (delegatedAt: number | null) => {
        delegating = delegatedAt === null ? [] : [{ id: ID, delegatedAt: iso(delegatedAt) }];
      },
      scheduled: (nextRunAt: number | null) => {
        scheduled = nextRunAt === null ? [] : [{ id: ID, nextRunAt: iso(nextRunAt) }];
      },
      retired: (value: boolean) => {
        isRetired = value;
      },
    };
  });

describe("Keep cache warm", () => {
  it.effect("pings 55 minutes after the latest request, once per due time", () =>
    Effect.gen(function* () {
      const h = yield* harness(withMode(warm()));
      yield* h.reconcile(ThreadId.make("unrelated"));
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      expect(h.pings).toHaveLength(0);
      yield* TestClock.setTime(0);
      yield* h.reconcile();
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS - 1);
      expect(h.pings).toHaveLength(0);
      yield* TestClock.adjust(1);
      yield* Effect.all([h.reconcile(), h.reconcile()], { concurrency: "unbounded" });
      expect(h.pings.map((ping) => ping.dueMs)).toEqual([KEEP_WARM_INTERVAL_MS]);
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      expect(h.pings.map((ping) => ping.dueMs)).toEqual([
        KEEP_WARM_INTERVAL_MS,
        2 * KEEP_WARM_INTERVAL_MS,
      ]);
    }).pipe(Effect.scoped),
  );

  it.effect("waits while a run is active or a message is queued", () =>
    Effect.gen(function* () {
      const h = yield* harness(withMode(warm()), thread({ status: "running", activeRunId: null }));
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      yield* h.reconcile();
      h.thread({ status: "completed", hasPendingRuns: true });
      yield* h.reconcile();
      expect(h.pings).toHaveLength(0);
      h.thread({ hasPendingRuns: false });
      yield* h.reconcile();
      expect(h.pings).toHaveLength(1);
    }).pipe(Effect.scoped),
  );

  it.effect("stops 24 hours after the user's latest message; a new message restarts them", () =>
    Effect.gen(function* () {
      const h = yield* harness(withMode(warm()));
      yield* h.reconcile();
      yield* TestClock.adjust(20 * HOUR);
      h.thread({ latestUserMessageAt: iso(20 * HOUR), latestRunAt: iso(20 * HOUR) });
      yield* h.reconcile();
      yield* TestClock.adjust(4 * HOUR);
      expect(h.mode()).toMatchObject({ stopped: null });
      yield* TestClock.adjust(20 * HOUR);
      expect(h.mode()).toMatchObject({
        stopped: { at: iso(20 * HOUR + KEEP_WARM_MAX_AWAY_MS), reason: "userAway" },
      });
      const sent = h.pings.length;
      yield* TestClock.adjust(2 * HOUR);
      expect(h.pings).toHaveLength(sent);
    }).pipe(Effect.scoped),
  );

  it.effect(
    "honors a shorter per-activation away cap after the later of enabledAt and user message",
    () =>
      Effect.gen(function* () {
        const h = yield* harness(
          withMode(warm({ enabledAt: iso(2 * HOUR), maxAwayMs: 9 * HOUR })),
          thread({ latestRunAt: iso(0), latestUserMessageAt: iso(0) }),
        );
        yield* TestClock.adjust(2 * HOUR);
        yield* h.reconcile();
        // 9 hours from enabledAt (hour 2) is hour 11; a user message at hour 5 moves it to hour 14.
        yield* TestClock.adjust(3 * HOUR);
        h.thread({ latestUserMessageAt: iso(5 * HOUR), latestRunAt: iso(5 * HOUR) });
        yield* h.reconcile();
        yield* TestClock.adjust(6 * HOUR);
        expect(h.mode()).toMatchObject({ stopped: null });
        yield* TestClock.adjust(3 * HOUR);
        expect(h.mode()).toMatchObject({
          stopped: { at: iso(14 * HOUR), reason: "userAway" },
        });
      }).pipe(Effect.scoped),
  );

  it.effect("stops when the provider reports a usage limit", () =>
    Effect.gen(function* () {
      const h = yield* harness(withMode(warm()));
      h.providers([provider(100)]);
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      yield* h.reconcile();
      expect(h.pings).toHaveLength(0);
      expect(h.mode()).toMatchObject({ stopped: { reason: "usageLimit" } });
    }).pipe(Effect.scoped),
  );

  it.effect("never pings a Wight thread", () =>
    Effect.gen(function* () {
      const h = yield* harness(withMode({ type: "wight", enabledAt: iso(0), expiresAt: null }));
      yield* h.reconcile();
      yield* TestClock.adjust(3 * HOUR);
      yield* h.reconcile();
      expect(h.pings).toHaveLength(0);
    }).pipe(Effect.scoped),
  );

  it.effect("open delegated tasks warm an idle thread without the switch until they end", () =>
    Effect.gen(function* () {
      const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
      h.delegating(0);
      yield* h.reconcile();
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      expect(h.pings).toEqual([
        {
          dueMs: KEEP_WARM_INTERVAL_MS,
          messageId: `keep-warm:${ID}:0:${KEEP_WARM_INTERVAL_MS}`,
          trigger: "delegatedTasks",
        },
      ]);
      // Derived, never written: the user's idle control still reads Off.
      expect(h.mode()).toBeUndefined();
      h.delegating(null);
      yield* h.reconcile();
      yield* TestClock.adjust(3 * HOUR);
      expect(h.pings).toHaveLength(1);
      expect(h.mode()).toBeUndefined();
    }).pipe(Effect.scoped),
  );

  it.effect(
    "open delegated tasks warm for 24 hours from the delegation, whatever the user writes",
    () =>
      Effect.gen(function* () {
        const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
        h.delegating(0);
        yield* h.reconcile();
        yield* TestClock.adjust(20 * HOUR);
        // The user writes to the parent at hour 20; a switch would now run until hour 44.
        h.thread({ latestUserMessageAt: iso(20 * HOUR), latestRunAt: iso(20 * HOUR) });
        yield* h.reconcile();
        yield* TestClock.adjust(20 * HOUR);
        expect(h.pings.length).toBeGreaterThan(0);
        expect(h.pings.every((ping) => ping.dueMs < KEEP_WARM_MAX_AWAY_MS)).toBe(true);
      }).pipe(Effect.scoped),
  );

  it.effect("a thread with no open delegated task and no switch is never pinged", () =>
    Effect.gen(function* () {
      const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
      yield* h.reconcile();
      yield* TestClock.adjust(3 * HOUR);
      yield* h.reconcile();
      expect(h.pings).toHaveLength(0);
    }).pipe(Effect.scoped),
  );

  it.effect("open delegated tasks never warm a non-Claude thread", () =>
    Effect.gen(function* () {
      const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
      h.providers([provider(0, "codex")]);
      h.delegating(0);
      yield* TestClock.adjust(3 * HOUR);
      yield* h.reconcile();
      expect(h.pings).toHaveLength(0);
      expect(h.mode()).toBeUndefined();
    }).pipe(Effect.scoped),
  );

  it.effect("the thread's own idle choice wins while active; open tasks warm after it stops", () =>
    Effect.gen(function* () {
      const switched = yield* harness(withMode(warm()));
      switched.delegating(0);
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      yield* switched.reconcile();
      expect(switched.pings.map((ping) => ping.trigger ?? "switch")).toEqual(["switch"]);

      const wight = yield* harness(withMode({ type: "wight", enabledAt: iso(0), expiresAt: null }));
      wight.delegating(0);
      yield* wight.reconcile();
      expect(wight.pings).toHaveLength(0);

      const stopped = yield* harness(
        withMode(warm({ stopped: { at: iso(0), reason: "userAway" } })),
      );
      stopped.delegating(0);
      yield* stopped.reconcile();
      expect(stopped.pings.map((ping) => ping.trigger)).toEqual(["delegatedTasks"]);
      expect(stopped.mode()).toMatchObject({ stopped: { reason: "userAway" } });
    }).pipe(Effect.scoped),
  );

  it.effect(
    "a bound scheduled run within 12 hours warms an idle thread until it starts or goes away",
    () =>
      Effect.gen(function* () {
        const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
        h.scheduled(4 * HOUR);
        yield* h.reconcile();
        yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
        expect(h.pings).toEqual([
          {
            dueMs: KEEP_WARM_INTERVAL_MS,
            messageId: `keep-warm:${ID}:0:${KEEP_WARM_INTERVAL_MS}`,
            trigger: "scheduledTask",
          },
        ]);
        // Derived, never written: the user's idle control still reads Off.
        expect(h.mode()).toBeUndefined();
        h.scheduled(null);
        yield* h.reconcile();
        yield* TestClock.adjust(3 * HOUR);
        expect(h.pings).toHaveLength(1);
        expect(h.mode()).toBeUndefined();
      }).pipe(Effect.scoped),
  );

  it.effect(
    "a bound scheduled run >12 hours away wakes on window entry and warms past 24 hours idle when still warm",
    () =>
      Effect.gen(function* () {
        const runAt = 30 * HOUR;
        const windowStart = runAt - SCHEDULED_RUN_KEEP_WARM_WINDOW_MS;
        const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
        h.scheduled(runAt);
        yield* h.reconcile();
        // Before the 12-hour window opens, nothing is pinged.
        yield* TestClock.adjust(windowStart - 30 * MINUTE);
        expect(h.pings).toHaveLength(0);
        // A run 30 minutes before the window opens leaves the 1-hour cache live at window entry.
        h.thread({ latestRunAt: iso(windowStart - 30 * MINUTE) });
        // Deadline wake opens the window without another reconcile call, then waits until 55m after that run.
        yield* TestClock.adjust(30 * MINUTE);
        expect(h.pings).toHaveLength(0);
        yield* TestClock.adjust(25 * MINUTE);
        expect(h.pings).toHaveLength(1);
        expect(h.pings[0]?.trigger).toBe("scheduledTask");
        // Continues warming past 24 hours idle all the way until the scheduled run, then stops.
        yield* TestClock.adjust(SCHEDULED_RUN_KEEP_WARM_WINDOW_MS + 2 * HOUR);
        expect(h.pings.some((ping) => ping.dueMs > KEEP_WARM_MAX_AWAY_MS)).toBe(true);
        expect(h.pings.every((ping) => ping.dueMs < runAt)).toBe(true);
        expect(h.mode()).toBeUndefined();
      }).pipe(Effect.scoped),
  );

  it.effect("a bound scheduled run does not ping a thread whose 1-hour cache is already cold", () =>
    Effect.gen(function* () {
      const runAt = 30 * HOUR;
      const windowStart = runAt - SCHEDULED_RUN_KEEP_WARM_WINDOW_MS;
      const h = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
      h.scheduled(runAt);
      yield* h.reconcile();
      // Idle since time 0: when the 12-hour window opens at hour 18, the cache is cold.
      yield* TestClock.adjust(windowStart + 2 * HOUR);
      expect(h.pings).toHaveLength(0);
      // A fresh run inside the window warms the cache again, so warming starts from that run.
      const freshRunAt = windowStart + 2 * HOUR;
      h.thread({ latestRunAt: iso(freshRunAt) });
      yield* h.reconcile();
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      expect(h.pings).toHaveLength(1);
      expect(h.pings[0]?.trigger).toBe("scheduledTask");
    }).pipe(Effect.scoped),
  );

  it.effect(
    "bound scheduled runs respect provider, retirement, past runs, and the thread's own idle choice",
    () =>
      Effect.gen(function* () {
        const recent = {
          latestRunAt: iso(2 * HOUR + 5 * MINUTE),
          latestRunCompletedAt: iso(2 * HOUR + 5 * MINUTE),
        };
        const codex = yield* harness(
          { ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} },
          thread(recent),
        );
        codex.providers([provider(0, "codex")]);
        codex.scheduled(4 * HOUR);
        yield* TestClock.adjust(3 * HOUR);
        yield* codex.reconcile();
        expect(codex.pings).toHaveLength(0);
        expect(codex.mode()).toBeUndefined();

        const retired = yield* harness(
          { ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} },
          thread(recent),
        );
        retired.retired(true);
        retired.scheduled(4 * HOUR);
        yield* retired.reconcile();
        expect(retired.pings).toHaveLength(0);

        const past = yield* harness(
          { ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} },
          thread(recent),
        );
        past.scheduled(2 * HOUR);
        yield* past.reconcile();
        expect(past.pings).toHaveLength(0);

        const switched = yield* harness(withMode(warm()), thread(recent));
        switched.scheduled(4 * HOUR);
        yield* switched.reconcile();
        expect(switched.pings.map((ping) => ping.trigger ?? "switch")).toEqual(["switch"]);

        const wight = yield* harness(
          withMode({ type: "wight", enabledAt: iso(0), expiresAt: null }),
          thread(recent),
        );
        wight.scheduled(4 * HOUR);
        yield* wight.reconcile();
        expect(wight.pings).toHaveLength(0);

        const stopped = yield* harness(
          withMode(warm({ stopped: { at: iso(0), reason: "userAway" } })),
          thread(recent),
        );
        stopped.scheduled(4 * HOUR);
        yield* stopped.reconcile();
        expect(stopped.pings.map((ping) => ping.trigger)).toEqual(["scheduledTask"]);
        expect(stopped.mode()).toMatchObject({ stopped: { reason: "userAway" } });
      }).pipe(Effect.scoped),
  );

  it.effect("a >60-minute turn that just completed is still warm for a bound scheduled run", () =>
    Effect.gen(function* () {
      const h = yield* harness(
        { ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} },
        thread({ latestRunAt: iso(0), latestRunCompletedAt: iso(90 * MINUTE) }),
      );
      h.scheduled(4 * HOUR);
      yield* TestClock.adjust(90 * MINUTE);
      yield* h.reconcile();
      expect(h.pings).toHaveLength(1);
      expect(h.pings[0]?.trigger).toBe("scheduledTask");
    }).pipe(Effect.scoped),
  );

  it.effect(
    "a cold scheduled task falls through to open delegated tasks, and an expired delegation yields to a warm scheduled task",
    () =>
      Effect.gen(function* () {
        // Thread is idle >1h (cold for scheduledTask) with an open delegated task.
        const cold = yield* harness({ ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} });
        cold.scheduled(4 * HOUR);
        cold.delegating(0);
        yield* TestClock.adjust(2 * HOUR);
        yield* cold.reconcile();
        expect(cold.pings.map((ping) => ping.trigger)).toEqual(["delegatedTasks"]);

        // Delegated task is >24h old (expired), while a recent run makes scheduledTask warm.
        const warmAfterExpiry = yield* harness(
          { ...DEFAULT_SERVER_SETTINGS, threadIdleModes: {} },
          thread({
            latestRunAt: iso(25 * HOUR),
            latestRunCompletedAt: iso(25 * HOUR),
          }),
        );
        warmAfterExpiry.delegating(0);
        warmAfterExpiry.scheduled(30 * HOUR);
        // Clock is already at 2h from the check above, so +23h55m reaches 25h55m (55m after the run).
        yield* TestClock.adjust(23 * HOUR + KEEP_WARM_INTERVAL_MS);
        yield* warmAfterExpiry.reconcile();
        expect(warmAfterExpiry.pings.map((ping) => ping.trigger)).toEqual(["scheduledTask"]);
      }).pipe(Effect.scoped),
  );

  it.effect("after a restart, a ping due while the server was down goes out once", () =>
    Effect.gen(function* () {
      const saved = withMode(warm({ hiddenRequestAt: iso(KEEP_WARM_INTERVAL_MS) }));
      yield* TestClock.adjust(4 * HOUR);
      const first = yield* harness(saved);
      yield* Effect.all([first.reconcile(), first.reconcile()], { concurrency: "unbounded" });
      // A second start before the first recorded its ping reuses the same command identity.
      const second = yield* harness(saved);
      yield* second.reconcile();
      expect(first.pings).toEqual(second.pings);
      expect(first.pings).toEqual([
        {
          dueMs: 2 * KEEP_WARM_INTERVAL_MS,
          messageId: `keep-warm:${ID}:0:${2 * KEEP_WARM_INTERVAL_MS}`,
        },
      ]);
    }).pipe(Effect.scoped),
  );

  it.each([
    ["deleted", { deletedAt: DateTime.makeUnsafe(1) }, { type: "remove" }],
    ["archived", { archivedAt: DateTime.makeUnsafe(1) }, { type: "stop", reason: "archived" }],
    ["settled", { settledOverride: "settled" as const }, { type: "stop", reason: "settled" }],
    [
      "in usage-limit recovery",
      { limitRecovery: limitRecovery("run-1") },
      { type: "stop", reason: "usageLimit" },
    ],
    [
      "whose last ping hit the usage limit",
      {
        latestRunPromptId: keepWarmPingMessageId(ID, warm(), KEEP_WARM_INTERVAL_MS),
        latestRunFailureClass: "usage_limit",
      },
      { type: "stop", reason: "usageLimit" },
    ],
  ] as const)("a %s thread is not pinged", (_name, patch, decision) => {
    expect(
      decideKeepWarm({
        mode: warm(),
        thread: thread(patch),
        retired: false,
        provider: provider(0),
        now: 2 * HOUR,
      }),
    ).toEqual(decision);
  });

  it("a usage limit that newer runs got past does not stop the pings", () => {
    expect(
      decideKeepWarm({
        mode: warm(),
        thread: thread({ limitRecovery: limitRecovery("run-0") }),
        retired: false,
        provider: provider(64),
        now: 2 * HOUR,
      }),
    ).toEqual({ type: "ping", dueMs: KEEP_WARM_INTERVAL_MS });
  });

  it("an earlier activation's refused ping does not stop a new activation", () => {
    const earlier = keepWarmPingMessageId(ID, warm(), KEEP_WARM_INTERVAL_MS);
    expect(
      decideKeepWarm({
        mode: warm({ enabledAt: iso(2 * HOUR) }),
        thread: thread({ latestRunPromptId: earlier, latestRunFailureClass: "usage_limit" }),
        retired: false,
        provider: provider(0),
        now: 2 * HOUR,
      }),
    ).toEqual({ type: "ping", dueMs: KEEP_WARM_INTERVAL_MS });
  });

  it.effect("records a request the shell hides, so clients show the server's next ping", () =>
    Effect.gen(function* () {
      // A silent idle compaction ran at minute 58 after a shown run at minute 0.
      const h = yield* harness(
        withMode(warm()),
        thread({ latestRunAt: iso(58 * MINUTE), shownRunAt: iso(0) }),
      );
      yield* h.reconcile();
      expect(h.mode()).toMatchObject({ hiddenRequestAt: iso(58 * MINUTE) });
      yield* TestClock.adjust(KEEP_WARM_INTERVAL_MS);
      expect(h.pings).toHaveLength(0);
      yield* TestClock.adjust(58 * MINUTE);
      expect(h.pings.map((ping) => ping.dueMs)).toEqual([58 * MINUTE + KEEP_WARM_INTERVAL_MS]);
    }).pipe(Effect.scoped),
  );

  it("stops on a provider without an hour-long cache, but not before providers load", () => {
    const input = { mode: warm(), thread: thread(), retired: false, now: 2 * HOUR };
    expect(decideKeepWarm({ ...input, provider: provider(0, "codex") })).toEqual({
      type: "stop",
      reason: "unsupportedProvider",
    });
    expect(decideKeepWarm({ ...input, provider: undefined })).toEqual({
      type: "wait",
      until: KEEP_WARM_MAX_AWAY_MS,
    });
  });
});
