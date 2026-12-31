import { CommandId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2StoredEvent } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export class ForkStateOnlyCommitError extends Schema.TaggedError<ForkStateOnlyCommitError>()(
  "ForkStateOnlyCommitError",
  { commandId: CommandId, kind: Schema.Literals(["missing_plan", "core_effects"]) },
) {}

export function validateForkStateOnlyCommand(input: {
  readonly commandId: CommandId;
  readonly events: ReadonlyArray<unknown>;
  readonly cancelUnsettledEffects?: unknown;
  readonly forkPlans?: ReadonlyArray<unknown>;
  readonly effects: ReadonlyArray<unknown>;
}) {
  // Upstream commits effect-only commands, such as a Stop that queues only its delegated-task stops.
  if (input.events.length > 0 || input.effects.length > 0) return Effect.void;
  if ((input.forkPlans?.length ?? 0) === 0)
    return Effect.fail(
      new ForkStateOnlyCommitError({ commandId: input.commandId, kind: "missing_plan" }),
    );
  if (input.cancelUnsettledEffects !== undefined)
    return Effect.fail(
      new ForkStateOnlyCommitError({ commandId: input.commandId, kind: "core_effects" }),
    );
  return Effect.void;
}

/** State-only fork commands and effect-only commands keep a receipt at the latest sequence. */
export function forkCommitSequence<E, R>(
  input: {
    readonly commandId: CommandId;
    readonly events: ReadonlyArray<unknown>;
    readonly forkPlans?: ReadonlyArray<unknown>;
    readonly effects: ReadonlyArray<unknown>;
  },
  storedEvents: ReadonlyArray<OrchestrationV2StoredEvent>,
  latestThreadSequence: Effect.Effect<number, E, R>,
): Effect.Effect<number, E | ForkStateOnlyCommitError, R> {
  const sequence = storedEvents.at(-1)?.sequence;
  if (sequence !== undefined) return Effect.succeed(sequence);
  // A validated event-bearing command can become a no-op after item normalization.
  // It still commits its receipt and core effects at the current thread sequence.
  if (input.events.length > 0) return latestThreadSequence;
  if ((input.forkPlans?.length ?? 0) === 0 && input.effects.length === 0)
    return Effect.fail(
      new ForkStateOnlyCommitError({ commandId: input.commandId, kind: "missing_plan" }),
    );
  return latestThreadSequence;
}
