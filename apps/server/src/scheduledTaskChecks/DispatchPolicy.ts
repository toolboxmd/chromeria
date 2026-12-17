import {
  ModelSelection,
  type ScheduledTask,
  type ScheduledTaskError,
  type ScheduledTaskId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Schema from "effect/Schema";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

/** Prism's pick for a role task without an outcome check: a new thread's model, and the role's kit. */
export const ScheduledTaskRole = Schema.Struct({
  modelSelection: ModelSelection,
  kitText: Schema.NullOr(Schema.String),
});

/**
 * What upstream's `runTask` does with one fire, decided before the task is marked running:
 * `upstream` dispatches as upstream would, with the task's role if it has one; `skip` drops a fire
 * while the run is unfinished, its slot already consumed; `fork` dispatches the run the fork
 * already recorded.
 */
export type ScheduledTaskDispatchDecision =
  | { readonly _tag: "upstream"; readonly role?: typeof ScheduledTaskRole.Type | undefined }
  | { readonly _tag: "skip" }
  | {
      readonly _tag: "fork";
      readonly dispatch: Effect.Effect<void, ScheduledTaskDispatchFailed>;
      readonly manualReceipt?: { readonly runId: string; readonly requestId: string };
    };

export class ScheduledTaskDispatchRefused extends Schema.TaggedError<ScheduledTaskDispatchRefused>()(
  "ScheduledTaskDispatchRefused",
  { message: Schema.String },
) {}

export class ScheduledTaskDispatchFailed extends Schema.TaggedError<ScheduledTaskDispatchFailed>()(
  "ScheduledTaskDispatchFailed",
  { message: Schema.String },
) {}

export interface ScheduledTaskDispatchPolicyShape {
  readonly beforeDefinitionChange: (
    id: ScheduledTaskId,
    operation: "move" | "edit" | "resume",
  ) => Effect.Effect<void, ScheduledTaskError>;
  readonly decide: (input: {
    readonly task: ScheduledTask;
    readonly trigger: "scheduled" | "manual" | "webhook";
    readonly startedAt: DateTime.DateTime;
    readonly manualRequestId?: string;
  }) => Effect.Effect<ScheduledTaskDispatchDecision, ScheduledTaskDispatchRefused>;
}

const upstreamDecision: ScheduledTaskDispatchDecision = { _tag: "upstream" };

export class ScheduledTaskDispatchPolicy extends Context.Reference<ScheduledTaskDispatchPolicyShape>(
  "t3/scheduledTaskChecks/ScheduledTaskDispatchPolicy",
  {
    defaultValue: () => ({
      beforeDefinitionChange: () => Effect.void,
      decide: () => Effect.succeed(upstreamDecision),
    }),
  },
) {}

/** The prompt and model one fire dispatches, with its role's kit and pick applied. */
export const asRole = (
  decision: ScheduledTaskDispatchDecision,
  fire: { readonly prompt: string; readonly modelSelection: ModelSelection },
) => {
  const role = decision._tag === "upstream" ? decision.role : undefined;
  if (role === undefined) return fire;
  return {
    prompt: role.kitText === null ? fire.prompt : `${role.kitText}\n\n${fire.prompt}`,
    modelSelection: role.modelSelection,
  };
};

/**
 * Upstream's launch or send for one fire, or the fork's own dispatch when the
 * policy took the fire; wraps the upstream call in place so its arguments and
 * fallback stay upstream's.
 */
export const dispatchVia =
  <I, A, E>(decision: ScheduledTaskDispatchDecision, upstream: (input: I) => Effect.Effect<A, E>) =>
  (input: I): Effect.Effect<A | void, E | ScheduledTaskDispatchFailed> =>
    decision._tag === "fork" ? decision.dispatch : upstream(input);
