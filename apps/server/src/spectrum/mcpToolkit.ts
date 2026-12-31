import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import { requestNamespace } from "../mcp/requestIdentity.ts";
import { BareLaunchRequest } from "@t3tools/contracts/bareLaunch";
import * as McpRouting from "../mcp/McpRouting.ts";
import { CommandId, NodeId, ThreadId, TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { PrismRole, PrismLane } from "@t3tools/contracts/prism";
import { SpectrumRelayRounds, SpectrumTurnsPerColor } from "@t3tools/contracts/spectrumSettings";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as Invocation from "../mcp/McpInvocationContext.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import {
  readThread,
  newCommandId,
  unavailable,
  assertTargetWithinLimits,
} from "../mcp/threadAccess.ts";
import * as Launch from "./LaunchService.ts";
import { assertSameLink } from "../mcp/linkOrigin.ts";
import { whiteOf, type Participant } from "./state.ts";

const Candidate = Schema.Struct({
  selection: Schema.optional(ModelSelection),
  instanceId: Schema.optional(TrimmedNonEmptyString),
  model: Schema.optional(TrimmedNonEmptyString),
  effort: Schema.optional(TrimmedNonEmptyString),
});
const Color = Schema.Struct({
  bare: Schema.optional(BareLaunchRequest),
  label: TrimmedNonEmptyString,
  role: Schema.optional(PrismRole),
  lane: Schema.optional(PrismLane),
  selection: Schema.optional(ModelSelection),
  instructions: Schema.optional(Schema.String),
  instanceId: Schema.optional(TrimmedNonEmptyString),
  model: Schema.optional(TrimmedNonEmptyString),
  effort: Schema.optional(TrimmedNonEmptyString),
  fallbacks: Schema.optional(Schema.Array(Candidate).check(Schema.isMaxLength(4))),
});
const White = Schema.Struct({
  bare: Schema.optional(BareLaunchRequest),
  role: Schema.optional(PrismRole),
  lane: Schema.optional(PrismLane),
  selection: Schema.optional(ModelSelection),
  instanceId: Schema.optional(TrimmedNonEmptyString),
  model: Schema.optional(TrimmedNonEmptyString),
  effort: Schema.optional(TrimmedNonEmptyString),
  fallbacks: Schema.optional(Schema.Array(Candidate).check(Schema.isMaxLength(4))),
});
const Member = Schema.Struct({
  threadId: ThreadId,
  label: Schema.String,
  instanceId: Schema.String,
  model: Schema.String,
  selection: ModelSelection,
});
export const StartSpectrumInput = Schema.Struct({
  callerThreadId: Schema.optional(ThreadId),
  clientRequestId: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(512))),
  question: TrimmedNonEmptyString,
  title: Schema.optional(TrimmedNonEmptyString),
  colors: Schema.optional(Schema.Array(Color).check(Schema.isMinLength(2), Schema.isMaxLength(8))),
  mode: Schema.optional(Schema.Literals(["council", "free"])),
  limit: Schema.optional(Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 100 }))),
  white: Schema.optional(Schema.Union([White, TrimmedNonEmptyString])),
  relayRounds: Schema.optional(SpectrumRelayRounds),
  turnsPerColor: Schema.optional(SpectrumTurnsPerColor),
  moderator: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
});
export const StartSpectrumResult = Schema.Struct({
  threadId: ThreadId,
  taskId: Schema.NullOr(NodeId),
  callerThreadId: ThreadId,
  mode: Schema.Literals(["council", "free"]),
  participants: Schema.Array(Member),
  white: Member,
});
const member = (participant: Participant) => ({
  threadId: participant.threadId,
  label: participant.label,
  instanceId: participant.selection.instanceId,
  model: participant.selection.model,
  selection: participant.selection,
});
export const SpectrumToolkit = Toolkit.make(
  Tool.make("start_spectrum", {
    description:
      "Open a visible provider-less Spectrum transcript with Drafter Colors chosen through Prism. Scope each Spectrum to one independent problem. Start a separate Spectrum for unrelated problems or a new unrelated topic; follow-up messages clarify or constrain the same problem. Council runs independent answers, at least two relay barriers and White's synthesis. Free mode opens in Color order, then White picks each next speaker with NEXT: <label> or DONE and writes the closing summary. All replies are relayed verbatim. Send normal messages to join at the next barrier, reopen to continue after the report finishes or is explicitly abandoned, and Stop to cancel owned Drafter work. Omitted colors, White, mode and limits use Spectrum settings for the caller’s project/environment. Configure default slots and White in Settings > Spectrum, then pass only question. Explicit colors replace all slots and inherit no fallbacks. White is a separate member, not a Color: it gives no council answer and takes no free-mode turn. Pass white as a Color (selection or instanceId/model/effort, role, lane, fallbacks); the worker's ui lane is refused for Colors and White; with saved slots an omitted white uses the saved White, and with explicit colors a copy of the first Color's model. For compatibility, white as a Color label or moderator as a zero-based Color index makes White a copy of that Color's model, and that Color still speaks. relayRounds is council reply rounds (minimum 2); turnsPerColor (1-12) times the number of Colors sets the free-mode cap on Color turns. Legacy limit overrides the current mode’s total limit. A Color's or White's fallbacks are tried in order only when its turn cannot start. Started by an agent from its own thread, the Spectrum is that thread's delegated task: taskId works with task_status (the report is its result) and task_cancel (Stop); the report message is the only wake.",
    parameters: McpRouting.parameters(StartSpectrumInput),
    success: StartSpectrumResult,
    failure: OrchestratorMcpFailure,
    failureMode: "return",
    dependencies: [
      SecureRandom.SecureRandom,
      Invocation.McpInvocationContext,
      Threads.ThreadManagementService,
      Launch.SpectrumLaunchService,
    ],
  }).annotate(Tool.Title, "Start Spectrum"),
);
const MAX_RAW_SPECTRUM_KEY_CHARS = 200;
const spectrumKey = (namespace: string, request: string) => {
  const raw = `spectrum:${encodeURIComponent(namespace)}:${encodeURIComponent(request)}`;
  return raw.length <= MAX_RAW_SPECTRUM_KEY_CHARS
    ? raw
    : `spectrum:sha256:${Hex.encode(sha256(new TextEncoder().encode(raw)))}`;
};

const isMcpFailure = Schema.is(OrchestratorMcpFailure);
export const layer = McpToolAccess.toLayer(SpectrumToolkit, {
  start_spectrum: McpToolAccess.startsThreads(
    () => ({}),
    (input) =>
      Effect.gen(function* () {
        const context = yield* readThread(input.callerThreadId);
        const { scope, projection } = context;
        yield* assertSameLink(context, projection.thread);
        yield* assertTargetWithinLimits(context.limits, projection.thread);
        const launch = yield* Launch.SpectrumLaunchService;
        const caller = yield* (yield* Threads.ThreadManagementService)
          .getThreadShell(projection.thread.id)
          .pipe(Effect.mapError(unavailable));
        if (caller === null)
          return yield* new OrchestratorMcpFailure({
            code: "thread_not_found",
            message: "The Spectrum caller was not found.",
          });
        const request = input.clientRequestId ?? String(yield* newCommandId());
        const key = spectrumKey(requestNamespace(scope), request);
        const state = yield* launch
          .register({
            commandId: CommandId.make(`${key}:register`),
            threadId: ThreadId.make(key),
            callerThreadId: projection.thread.id,
            callerRunId: caller.activeRunId,
            delegatedTask: scope.thread?.threadId === projection.thread.id,
            question: input.question,
            ...(input.title === undefined ? {} : { title: input.title }),
            colors: input.colors,
            mode: input.mode,
            limit: input.limit,
            moderator: input.moderator,
            white: input.white,
            relayRounds: input.relayRounds,
            turnsPerColor: input.turnsPerColor,
          })
          .pipe(
            Effect.mapError((error) =>
              error._tag === "SpectrumStartValidationError"
                ? new OrchestratorMcpFailure({ code: "invalid_request", message: error.message })
                : isMcpFailure(error.cause)
                  ? error.cause
                  : unavailable(),
            ),
          );
        return {
          threadId: state.threadId,
          taskId: state.delegatedTaskId,
          callerThreadId: state.callerThreadId,
          mode: state.mode,
          participants: state.participants.map(member),
          white: member(whiteOf(state)),
        };
      }),
    { refused: "Spectrum cannot be started through a peer link." },
  ),
});
