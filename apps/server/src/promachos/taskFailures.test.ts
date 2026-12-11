import { assert, it } from "@effect/vitest";
import { EnvironmentId, EventId, NodeId, RunId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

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
const runIds = (record: { readonly failures?: ReadonlyArray<{ readonly runId: string }> }) =>
  record.failures?.map((failure) => failure.runId);

it("keeps every failure through later successes and repeats", () => {
  const first = recordTaskFailure(task(), run("r1", "failed"));
  assert.deepEqual(first.failures, [{ runId: RunId.make("r1"), completedAt: minute(1) }]);
  // A later success must not erase the failure nobody has reported yet.
  const afterSuccess = recordTaskFailure(task(first), run("r2", "completed"));
  const repeated = recordTaskFailure(task(afterSuccess), run("r1", "failed"));
  assert.deepEqual(runIds(repeated), ["r1"]);
  assert.deepEqual(recordTaskFailure(task(), run("r3", "interrupted")), {});
});

it("records a pre-upgrade remote failure before a later success overwrites it", () => {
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
  const recorded = recordTaskFailure(legacy, run("remote-3", "completed", 5));
  assert.deepEqual(recorded.failures, [
    {
      runId: RunId.make("remote-2"),
      completedAt: minute(3),
      runGroupId: NodeId.make("g1"),
    },
  ]);
});

it("keeps every failure past twenty, reported or not, so a fork at an earlier run sees them", () => {
  const failures = Array.from({ length: 60 }, (_, n) => ({
    runId: RunId.make(`r${n}`),
    completedAt: minute(n % 60),
    sequence: n * 10,
  }));
  const recorded = recordTaskFailure(task({ failures }), run("r60", "failed", 1));
  assert.equal(recorded.failures?.length, 61);
  assert.deepEqual(recorded.failures?.slice(0, 60), failures);
  assert.isTrue(failuresDiffer(failures, recorded.failures));
  assert.isFalse(failuresDiffer(recorded.failures, recorded.failures));
});
