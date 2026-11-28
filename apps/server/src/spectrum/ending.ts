import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS, type OrchestrationV2Run } from "@t3tools/contracts";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

import { runOutcome } from "../orchestration-v2/RestartBackgroundNote.ts";
import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
import { isWhiteCall } from "./freeMode.ts";
import type { SpectrumRound, SpectrumState } from "./state.ts";

/** How a Spectrum ended. `round` is the round that failed or could not start. */
export type SpectrumEnding =
  | { readonly type: "completed" }
  | { readonly type: "stopped" }
  | { readonly type: "failed"; readonly cause: string; readonly round: SpectrumRound };

const LIMIT = PROVIDER_SEND_TURN_MAX_INPUT_CHARS.toLocaleString("en-US");

export const inputTooLongCause = (label: string, round: SpectrumRound) =>
  `${label}'s ${round.phase} input is over the ${LIMIT} character limit`;

/** Why a Color's run gave no reply, from its own records. */
export function failedRunCause(
  label: string,
  reason: "run-ended" | "missing-reply",
  run: OrchestrationV2Run,
  turnItems: Parameters<typeof latestRootProviderFailure>[1],
): string {
  if (reason === "missing-reply") return `${label} finished without a reply`;
  const failure = latestRootProviderFailure(run, turnItems);
  if (failure !== null) return `${label}'s run failed: ${failure.message.replace(/\.+$/, "")}`;
  const outcome = runOutcome(run);
  return `${label}'s run ${outcome === "failed" ? "failed" : `was ${outcome.replace("_", " ")}`}`;
}

/**
 * The newest transcript entries that fit the report under the provider input limit: the
 * report is itself a turn on the caller's thread. Entries are never cut, only left out.
 */
function withTranscript(header: string, said: ReadonlyArray<string>): string {
  const compose = (omitted: number, kept: ReadonlyArray<string>) =>
    [
      header,
      omitted === 0
        ? ""
        : `(${omitted} earlier transcript ${omitted === 1 ? "entry is" : "entries are"} left out to fit this report; the Spectrum thread keeps them all.)`,
      ...kept,
    ]
      .filter(Boolean)
      .join("\n\n");
  let kept = 0;
  while (
    kept < said.length &&
    !providerPromptExceedsInputLimit({
      text: compose(said.length - kept - 1, said.slice(said.length - kept - 1)),
    })
  )
    kept++;
  return compose(said.length - kept, said.slice(said.length - kept));
}

/**
 * The caller's report. `said` is the transcript's assistant entries, oldest first. A council
 * that fails after a complete round still hands over what was said, with the cause.
 */
export function endingReport(
  state: SpectrumState,
  ending: SpectrumEnding,
  said: ReadonlyArray<string>,
): string {
  if (ending.type === "stopped")
    return state.mode === "free" ? "Spectrum stopped before White's summary." : "Spectrum stopped.";
  if (ending.type === "completed") return withTranscript("Spectrum completed.", said);
  if (state.mode === "free")
    return isWhiteCall(ending.round)
      ? withTranscript(`Spectrum ended without White's summary: ${ending.cause}.`, said)
      : `Spectrum could not finish: ${ending.cause}.`;
  return ending.round.step === 0
    ? `Spectrum could not finish: ${ending.cause}.`
    : withTranscript(
        `Spectrum could not finish: ${ending.cause}. What the completed rounds said follows.`,
        said,
      );
}
