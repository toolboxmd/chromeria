import { ThreadId, type CommandId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";

export class ForkCommitGuardRejected extends Schema.TaggedError<ForkCommitGuardRejected>()(
  "ForkCommitGuardRejected",
  {
    threadId: ThreadId,
    kind: Schema.Literals([
      "retired",
      "lineage_incomplete",
      "state_conflict",
      "invalid_transition",
      "storage_failure",
    ]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message() {
    return `Fork transaction rejected: ${this.kind}.`;
  }
}

/** Domain-owned plans run inside the event/receipt transaction, never on receipt replay.
 * An accept_noop guard records only the receipt and skips every remaining plan and side effect. */
export interface ForkCommitPlan {
  readonly commandId?: CommandId;
  readonly events?: ReadonlyArray<OrchestrationV2DomainEvent>;
  readonly guards: ReadonlyArray<
    Effect.Effect<
      void | "accept_noop",
      ForkCommitGuardRejected,
      SqlClient.SqlClient | ProjectionStoreV2
    >
  >;
  readonly mutations: ReadonlyArray<
    Effect.Effect<void, ForkCommitGuardRejected, SqlClient.SqlClient | ProjectionStoreV2>
  >;
}
