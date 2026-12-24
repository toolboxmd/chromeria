import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { ScheduledTaskUpsertInput } from "@t3tools/contracts/scheduledTask";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import { afterEach, vi } from "vite-plus/test";

import * as BareLaunch from "../orchestration-v2/BareLaunch.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { ServerActivation } from "../serverActivation.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";

afterEach(() => vi.unstubAllEnvs());

const dependencies = Layer.mergeAll(
  Layer.mock(BareLaunch.BareLaunch)({}),
  NodeCrypto.layer,
  Scheduler.layer,
  ManagedPolicy.layerTest(),
  Layer.mock(ThreadLaunchService.ThreadLaunchService)({
    launch: () => Effect.die("synthetic dispatch failure"),
    isNonGitProject: () => Effect.succeed(false),
  }),
  Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
    namedProjectsRoot: "/projects",
    isScratchProject: () => Effect.succeed(false),
  }),
  Layer.mock(ThreadManagementService.ThreadManagementService)({}),
  Layer.mock(SecretRequests.SecretRequests)({}),
);
const decodeInput = Schema.decodeUnknownEffect(ScheduledTaskUpsertInput);
const input = {
  purposeIntent: { version: 1, intent: { type: "unscoped" } },
  commandId: "interval-duration",
  title: "Interval review",
  prompt: "Review the open pull requests.",
  enabled: true,
  projectId: "project-interval-duration",
  workspaceStrategy: { type: "root" },
  modelSelection: { instanceId: "codex", model: "gpt-5.4" },
  runtimeMode: "full-access",
  interactionMode: "default",
};

// Each launch takes two minutes, so a manual run can start before the run time and end after it.
const slowLaunchLayer = ScheduledTaskService.layer.pipe(
  Layer.provide(
    Layer.merge(
      dependencies,
      Layer.mock(ThreadLaunchService.ThreadLaunchService)({
        launch: () => TestClock.adjust("2 minutes").pipe(Effect.andThen(Effect.die("synthetic"))),
      }),
    ),
  ),
);

// `at` is the fork's one-time trigger; upstream's suite covers `runAt`.
it.effect.each([
  {
    field: "at",
    schedule: { type: "once", at: "2026-11-01T03:00:00-05:00" },
    expectedSchedule: { type: "once", at: "2026-11-01T03:00:00-05:00" },
  },
])(
  "runs a one-time schedule once and rejects past times: $field",
  ({ schedule, expectedSchedule }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-01T07:59:00.000Z"));
      yield* Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const decoded = yield* decodeInput({
          ...input,
          schedule,
        });
        const created = yield* service.upsert(decoded);
        expect(created.task.schedule).toEqual(expectedSchedule);
        expect(created.task.nextRunAt).toBe("2026-11-01T08:00:00.000Z");
        expect((yield* service.list()).tasks[0]?.schedule).toEqual(expectedSchedule);

        // A manual run that starts before the time keeps the scheduled run, even if it ends after.
        const early = yield* service.runNow({ id: created.task.id });
        expect(early.task.nextRunAt).toBe("2026-11-01T08:00:00.000Z");

        const due = yield* service.runNow({ id: created.task.id });
        expect(due.task.nextRunAt).toBeNull();
        expect((yield* service.list()).tasks[0]?.nextRunAt).toBeNull();

        yield* service.setEnabled({ id: created.task.id, enabled: false });
        const resumed = yield* service
          .setEnabled({ id: created.task.id, enabled: true })
          .pipe(Effect.flip);
        expect(resumed.message).toBe("The run time has passed. Pick a time in the future.");

        const past = yield* service
          .upsert({ ...decoded, commandId: undefined, title: "Late" })
          .pipe(Effect.flip);
        expect(past.message).toBe("The run time has passed. Pick a time in the future.");
      }).pipe(Effect.provide(slowLaunchLayer));
    }).pipe(
      Effect.provideService(ServerActivation, Effect.never),
      Effect.provide(SqlitePersistence.layerMemory),
    ),
);
