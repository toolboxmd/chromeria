import { RecoveryWaitSignals } from "../peer/recoveryWaitSignals.ts";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as SqlError from "effect/sql/SqlError";
import * as Store from "./RecoveryStore.ts";
import * as History from "./RecoveryHistory.ts";
import * as SqlClient from "effect/sql/SqlClient";
import { recoveryOutcomeFor } from "./recoveryOutcomePolicy.ts";
import { sameModelSelection, type RecoveryRecord } from "./recoveryPolicy.ts";

export type RecoveryProjection = Pick<
  OrchestrationV2ThreadProjection,
  "thread" | "runs" | "turnItems" | "runtimeRequests"
> & {
  /** When the usage-limit sweep resumes the latest run, or null when nothing will. */
  readonly limitResumeAt: string | null;
};

/** Retirement is observed by the caller and admitted atomically by the retirement commit guard. */
export class RecoveryCoordinator extends Context.Service<
  RecoveryCoordinator,
  {
    readonly observe: (
      projection: RecoveryProjection,
      retiredOrIncomplete: boolean,
    ) => Effect.Effect<RecoveryRecord | null, SqlError.SqlError>;
    readonly holdsResult: (threadId: ThreadId) => Effect.Effect<boolean, SqlError.SqlError>;
  }
>()("t3/prism/RecoveryCoordinator") {}

const make = Effect.gen(function* () {
  const store = yield* Store.RecoveryStore;
  const sql = yield* SqlClient.SqlClient;
  const signals = yield* RecoveryWaitSignals;
  const observe: RecoveryCoordinator["Service"]["observe"] = Effect.fn(
    "RecoveryCoordinator.observe",
  )(function* (projection, retiredOrIncomplete) {
    const run = latestExecutedRun(projection.runs);
    const failure = latestRootProviderFailure(run, projection.turnItems);
    const stopped = projection.turnItems.some(
      (item) => item.type === "run_interrupt_request" && item.runId === run?.id,
    );
    const blocked =
      retiredOrIncomplete ||
      stopped ||
      projection.thread.archivedAt !== null ||
      projection.thread.deletedAt !== null ||
      projection.thread.settledOverride === "settled" ||
      projection.runtimeRequests.some((request) => request.status === "pending") ||
      (run !== null && !sameModelSelection(projection.thread.modelSelection, run.modelSelection));
    const record =
      run !== null
        ? yield* store.reconcile({
            previous: null,
            run,
            failure,
            stoppedOrRetired: blocked,
            limitResumeAt: projection.limitResumeAt,
          })
        : null;
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          for (const source of projection.runs) {
            const existing = yield* History.readRecoveryOutcome(source.id);
            if (existing?.status === "decided") continue;
            const outcome = recoveryOutcomeFor({
              projection,
              run: source,
              latest: run,
              record,
              retiredOrIncomplete,
            });
            if (outcome !== null) yield* History.writeRecoveryOutcome(outcome);
          }
        }),
      )
      .pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.provideService(RecoveryWaitSignals, signals),
      );
    return record;
  });
  const holdsResult = Effect.fn("RecoveryCoordinator.holdsResult")(function* (threadId: ThreadId) {
    const record = yield* store.get(threadId);
    return record !== null && record.state !== "closed" && record.state !== "cancelled";
  });
  return RecoveryCoordinator.of({ observe, holdsResult });
});
export const layer = Layer.effect(RecoveryCoordinator, make).pipe(Layer.provide(Store.layer));
