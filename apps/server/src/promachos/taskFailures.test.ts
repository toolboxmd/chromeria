import { assert, it } from "@effect/vitest";
import { EnvironmentId, EventId, NodeId, RunId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { failuresDiffer, recordTaskFailure } from "./taskFailures.ts";

const minute = (n: number) => `2026-12-10T10:${String(n).padStart(2, "0")}:00.000Z`;
const run = (id: string, status: string, n = 1) => ({
  runId: RunId.make(id),
  status,
  completedAt: minute(n),
});
const task = (fields: object = {}) => ({
  id: NodeId.make("t1"),
  threadId: ThreadId.make("parent"),
  updatedAt: DateTime.makeUnsafe(minute(3)),
  ...fields,
});
const ordinal = (n: number) => Effect.succeed(n);
const noReports = Effect.succeed([]);
const runIds = (record: { readonly failures?: ReadonlyArray<{ readonly runId: string }> }) =>
  record.failures?.map((failure) => failure.runId);

it.effect(
  "keeps every failure through later successes and repeats, stamped with the thread's order",
  () =>
    Effect.gen(function* () {
      const first = yield* recordTaskFailure(task(), run("r1", "failed"), ordinal(7), noReports);
      assert.deepEqual(first.failures, [
        { runId: RunId.make("r1"), completedAt: minute(1), ordinal: 7 },
      ]);
      // A later success must not erase the failure nobody has reported yet.
      const afterSuccess = yield* recordTaskFailure(
        task(first),
        run("r2", "completed"),
        Effect.die("no ordinal needed"),
        noReports,
      );
      const repeated = yield* recordTaskFailure(
        task(afterSuccess),
        run("r1", "failed"),
        ordinal(9),
        noReports,
      );
      assert.deepEqual(runIds(repeated), ["r1"]);
      assert.deepEqual(
        yield* recordTaskFailure(task(), run("r3", "interrupted"), ordinal(9), noReports),
        {},
      );
    }),
);

it.effect("records a pre-upgrade remote failure before a later success overwrites it", () =>
  Effect.gen(function* () {
    const legacy = task({
      runGroupId: NodeId.make("g1"),
      remoteChild: {
        environmentId: EnvironmentId.make("cavallo"),
        label: "cavallo",
        originalResult: {
          runId: RunId.make("remote-1"),
          eventId: EventId.make("e1"),
          sequence: 1,
          status: "completed",
        },
        latestResult: {
          environmentId: EnvironmentId.make("cavallo"),
          threadId: ThreadId.make("remote-child"),
          runId: RunId.make("remote-2"),
          eventId: EventId.make("e2"),
          sequence: 2,
          status: "failed",
          text: "Boom",
          truncated: false,
        },
      },
    });
    const recorded = yield* recordTaskFailure(
      legacy,
      run("remote-3", "completed", 5),
      ordinal(4),
      noReports,
    );
    assert.deepEqual(recorded.failures, [
      {
        runId: RunId.make("remote-2"),
        completedAt: minute(3),
        runGroupId: NodeId.make("g1"),
        ordinal: 4,
      },
    ]);
  }),
);

it.effect("past the bound drops only reported failures, oldest first, by the thread's order", () =>
  Effect.gen(function* () {
    const failures = Array.from({ length: 20 }, (_, n) => ({
      runId: RunId.make(`r${n}`),
      completedAt: minute(n),
      ordinal: n * 10,
    }));
    // A report at ordinal `at` covers the failures stamped at or before it.
    const reports = (at: number) =>
      Effect.succeed([
        { kind: "failed", jobId: "t1", at: { threadId: "parent", ordinal: at, own: true } },
      ]);
    // 21 unreported: all stay.
    const unreported = yield* recordTaskFailure(
      task({ failures }),
      run("r20", "failed", 20),
      ordinal(200),
      reports(-1),
    );
    assert.equal(unreported.failures?.length, 21);
    // Reported through ordinal 10: r0 and r1 were reported, and both leave to get back to 20.
    const trimmed = yield* recordTaskFailure(
      task({ failures: unreported.failures }),
      run("r21", "failed", 21),
      ordinal(210),
      reports(10),
    );
    assert.deepEqual(runIds(trimmed)?.slice(0, 2), ["r2", "r3"]);
    assert.equal(trimmed.failures?.length, 20);
    // The record changed though its length did not, so the task's row is updated too.
    const swapped = yield* recordTaskFailure(
      task({ failures: trimmed.failures }),
      run("r22", "failed", 22),
      ordinal(220),
      reports(20),
    );
    assert.equal(swapped.failures?.length, 20);
    assert.isTrue(failuresDiffer(trimmed.failures, swapped.failures));
    assert.isFalse(failuresDiffer(swapped.failures, swapped.failures));
  }),
);
