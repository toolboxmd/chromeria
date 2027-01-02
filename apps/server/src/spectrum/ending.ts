import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";

import { runOutcome } from "../orchestration-v2/RestartBackgroundNote.ts";
import { providerPromptExceedsInputLimit } from "../scheduledTaskChecks/runPrompt.ts";
import { isWhiteCall } from "./freeMode.ts";
import { replyEntryId } from "./roundInput.ts";
import { membersOf, whiteOf, type SpectrumRound, type SpectrumState } from "./state.ts";

/** How a Spectrum ended. `round` is the round that failed or could not start. */
export type SpectrumEnding =
  | { readonly type: "completed" }
  | { readonly type: "stopped" }
  | { readonly type: "failed"; readonly cause: string; readonly round: SpectrumRound };

const LIMIT = PROVIDER_SEND_TURN_MAX_INPUT_CHARS.toLocaleString("en-US");

const LABEL_CHARS = 80;
/** A label is caller text, so a cause names it briefly and keeps room for the reason. */
const named = (label: string) =>
  label.length <= LABEL_CHARS ? label : `${label.slice(0, LABEL_CHARS - 1)}…`;

export const inputTooLongCause = (label: string, round: SpectrumRound) =>
  `${named(label)}'s ${round.phase} input is over the ${LIMIT} character limit`;

export const launchRefusedCause = (label: string, reason: string) =>
  `${named(label)}'s start was refused: ${reason.replace(/\.+$/, "")}`;

export const noSynthesisCause = (label: string, belowLimit: boolean) =>
  `${named(label)} asked for another reply round ${belowLimit ? "without any question" : "at the limit"} twice instead of writing the final answer`;

/** Why a Color's run gave no reply, from its own records. */
export function failedRunCause(
  label: string,
  reason: "run-ended" | "missing-reply",
  run: OrchestrationV2Run,
  turnItems: Parameters<typeof latestRootProviderFailure>[1],
): string {
  const who = named(label);
  if (reason === "missing-reply") return `${who} finished without a reply`;
  const failure = latestRootProviderFailure(run, turnItems);
  if (failure !== null) return `${who}'s run failed: ${failure.message.replace(/\.+$/, "")}`;
  const outcome = runOutcome(run);
  return `${who}'s run ${outcome === "failed" ? "failed" : `was ${outcome.replace("_", " ")}`}`;
}

const CAUSE_CHARS = 1_000;
const MAX_HEADER_CHARS = Math.floor(PROVIDER_SEND_TURN_MAX_INPUT_CHARS / 2);
const CUT = "\n[Cut to fit this report.]";

/** A cause can echo caller input, such as a malformed option, so the header stays bounded. */
const bounded = (cause: string) =>
  cause.length <= CAUSE_CHARS ? cause : `${cause.slice(0, CAUSE_CHARS - 1)}…`;

type Said = { readonly id: string; readonly text: string };

/**
 * Who said an entry, from the member thread its slot's command id names; labels can hold any
 * text, so the entry text cannot tell. An entry no member claims counts as its own speaker.
 */
function speakerOf(state: SpectrumState, entry: Said) {
  const [member] = membersOf(state)
    .filter((candidate) => entry.id.includes(`:${candidate.threadId}:start`))
    .sort((a, b) => b.threadId.length - a.threadId.length);
  return member === undefined
    ? { speaker: entry.id, label: undefined }
    : { speaker: member.threadId, label: member.label };
}

/** Cuts an entry to `room`; a long label shrinks first so the room goes to the answer. */
function cutTo(entry: { readonly label: string | undefined; readonly text: string }, room: number) {
  const prefix = entry.label === undefined ? "" : `[${entry.label}]\n`;
  const labelled = prefix.length > 0 && entry.text.startsWith(prefix);
  const head = labelled ? `[${named(entry.label!)}]\n` : "";
  const body = labelled ? entry.text.slice(prefix.length) : entry.text;
  return `${head}${body.slice(0, Math.max(0, room - head.length - CUT.length))}${CUT}`;
}

/**
 * The report is itself a turn on the caller's thread, so it fits the provider input limit.
 * Each member's latest entry (White's synthesis included) always appears: whole when all fit,
 * otherwise sharing the room equally, longer ones cut. Earlier entries follow while they fit.
 */
function withTranscript(
  header: string,
  entries: ReadonlyArray<{
    readonly speaker: string;
    readonly label: string | undefined;
    readonly text: string;
  }>,
): string {
  const said = entries.map((entry) => entry.text);
  const compose = (kept: ReadonlyArray<string>, omitted: number, cut: number) =>
    [
      header,
      omitted + cut === 0
        ? ""
        : `(${omitted} transcript ${omitted === 1 ? "entry is" : "entries are"} left out and ${cut} cut to fit this report; the Spectrum thread keeps them all whole.)`,
      ...kept,
    ]
      .filter(Boolean)
      .join("\n\n");
  const whole = compose(said, 0, 0);
  if (!providerPromptExceedsInputLimit({ text: whole })) return whole;
  const latest = new Set(new Map(entries.map((entry, index) => [entry.speaker, index])).values());
  const notice = (omitted: number, cut: number) => compose([], omitted, cut).length - header.length;
  const fits = (text: string) => !providerPromptExceedsInputLimit({ text });
  const select = (room: number) => {
    const kept = new Map<number, string>();
    // Each kept entry also costs its two-character separator.
    const required = [...latest].sort((a, b) => said[a]!.length - said[b]!.length);
    let free = room - 2 * required.length;
    required.forEach((index, position) => {
      const share = Math.floor(free / (required.length - position));
      const text = said[index]!;
      const taken = text.length <= share ? text : cutTo(entries[index]!, share);
      kept.set(index, taken);
      free -= taken.length;
    });
    for (let index = said.length - 1; index >= 0; index--)
      if (!kept.has(index) && said[index]!.length + 2 <= free) {
        kept.set(index, said[index]!);
        free -= said[index]!.length + 2;
      }
    const ordered = [...kept.keys()].sort((a, b) => a - b);
    const omitted = said.length - ordered.length;
    const cut = ordered.filter((index) => kept.get(index) !== said[index]).length;
    return {
      omitted,
      cut,
      text: compose(
        ordered.map((index) => kept.get(index)!),
        omitted,
        cut,
      ),
    };
  };
  const widest = notice(said.length, said.length);
  // Citation expansion can lengthen the text, so a refused fit retries with less room.
  for (let room = PROVIDER_SEND_TURN_MAX_INPUT_CHARS - header.length - widest; room > 0;) {
    const first = select(room);
    if (!fits(first.text)) {
      room = Math.floor(room * 0.9);
      continue;
    }
    // The notice was reserved at its widest; a second pass spends what it did not need.
    const wider = select(room + widest - notice(first.omitted, first.cut));
    return fits(wider.text) ? wider.text : first.text;
  }
  return compose([], said.length, 0);
}

function finalWhiteEntry(state: SpectrumState, said: ReadonlyArray<Said>): Said | undefined {
  if (state.round?.phase === "synthesis" || state.round?.phase === "summary") {
    const ids = new Set<string>(state.round.slots.map(replyEntryId));
    const fromRound = [...said].reverse().find((entry) => ids.has(entry.id));
    if (fromRound !== undefined) return fromRound;
  }
  const whiteId = whiteOf(state).threadId;
  return [...said].reverse().find((entry) => speakerOf(state, entry).speaker === whiteId);
}

function completedHeader(threadId: SpectrumState["threadId"]): string {
  const withId = `Spectrum completed. Full Spectrum transcript: t3_thread_read with threadId "${threadId}".`;
  if (withId.length <= MAX_HEADER_CHARS && !providerPromptExceedsInputLimit({ text: withId }))
    return withId;
  return "Spectrum completed. The Spectrum thread keeps the full transcript (look up its threadId in the start_spectrum result or task_status).";
}

/**
 * Completed Spectrums deliver only White's final entry plus a thread reference; failed councils
 * after a complete round hand over completed rounds while leaving failed-round replies in the thread.
 */
export function endingReport(
  state: SpectrumState,
  ending: SpectrumEnding,
  said: ReadonlyArray<Said>,
): string {
  if (ending.type === "stopped")
    return state.mode === "free" ? "Spectrum stopped before White's summary." : "Spectrum stopped.";
  const attributed = (kept: ReadonlyArray<Said>) =>
    kept.map((entry) => ({ ...speakerOf(state, entry), text: entry.text }));
  if (ending.type === "completed") {
    const header = completedHeader(state.threadId);
    const white = finalWhiteEntry(state, said);
    return withTranscript(header, attributed(white === undefined ? said : [white]));
  }
  const cause = bounded(ending.cause);
  const partial = new Set<string>(ending.round.slots.map(replyEntryId));
  const completed = attributed(said.filter((entry) => !partial.has(entry.id)));
  if (state.mode === "free")
    return isWhiteCall(ending.round)
      ? withTranscript(`Spectrum ended without White's summary: ${cause}.`, completed)
      : `Spectrum could not finish: ${cause}.`;
  return ending.round.step === 0
    ? `Spectrum could not finish: ${cause}.`
    : withTranscript(
        `Spectrum could not finish: ${cause}. What the completed rounds said follows.`,
        completed,
      );
}
