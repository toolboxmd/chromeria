import { RunId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { withTaskFailure } from "./taskFailures.ts";

const run = (id: string, status: string) => ({
  runId: RunId.make(id),
  status,
  completedAt: `2026-12-10T10:00:0${id.length % 10}.000Z`,
});

describe("withTaskFailure", () => {
  it("keeps every failure through later successes, repeats and follow-up failures", () => {
    const first = withTaskFailure({}, run("r1", "failed"));
    // A later success must not erase the failure nobody has reported yet.
    const afterSuccess = withTaskFailure(first, run("r2", "completed"));
    const repeated = withTaskFailure(afterSuccess, run("r1", "failed"));
    const again = withTaskFailure(repeated, run("r3", "failed"));
    expect(again.failures?.map((failure) => failure.runId)).toEqual(["r1", "r3"]);
    expect(withTaskFailure({}, run("r4", "interrupted"))).toEqual({});
  });
});
