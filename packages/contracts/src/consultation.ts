import * as Schema from "effect/Schema";

import { MessageId, NodeId, RunId, ThreadId } from "./baseSchemas.ts";

/** Fork: consultations, side chats an agent opens on another thread (toolboxmd/chromeria#1601). */

/** Stored on the side chat's lineage; `parentThreadId` there is the consulted thread. */
export const ConsultationOpener = Schema.Struct({ openerThreadId: ThreadId });
export type ConsultationOpener = typeof ConsultationOpener.Type;

/**
 * Fork: the outcome sent to the consulted thread (toolboxmd/chromeria#1602). `runId` and `delivery`
 * are what the first send returned, so a retry returns the same.
 */
export const ConsultationAgreement = Schema.Struct({
  state: Schema.Literals(["agreed", "cancelled"]),
  runId: RunId,
  delivery: Schema.Literals(["started", "queued"]),
});
export type ConsultationAgreement = typeof ConsultationAgreement.Type;

/** Stored on the opener's `thread_created` item. `threadId` is the consulted thread. */
export const ConsultationMark = Schema.Struct({
  threadId: ThreadId,
  agreement: Schema.optional(ConsultationAgreement),
});
export type ConsultationMark = typeof ConsultationMark.Type;

/** Marks the agreement's message in the consulted thread; its sender is the asking thread. */
export const AgreementMark = Schema.Struct({
  consultationThreadId: ThreadId,
  /** The asking thread's title when it sent the agreement. */
  askingTitle: Schema.String,
});
export type AgreementMark = typeof AgreementMark.Type;

/**
 * Opens the stored text, so it reaches every provider, also a bare one, as text: never as the
 * command an outcome such as `/health returned 503` starts with.
 */
const AGREEMENT_HEADING = "Agreed with this thread's agent in a side chat:\n\n";
export const agreementMessageText = (outcome: string): string => `${AGREEMENT_HEADING}${outcome}`;
export const agreementOutcome = (text: string): string =>
  text.startsWith(AGREEMENT_HEADING) ? text.slice(AGREEMENT_HEADING.length) : text;
/** A message's text as a notice quotes it: an agreement without its heading. */
export const shownMessageText = (message: {
  readonly text: string;
  readonly context?: { readonly agreement?: AgreementMark | undefined } | undefined;
}): string =>
  message.context?.agreement === undefined ? message.text : agreementOutcome(message.text);

export const isConsultation = (thread: {
  readonly lineage: { readonly consultation?: ConsultationOpener | undefined };
}): boolean => thread.lineage.consultation !== undefined;

/** The opener's first message, and the run whose timeline shows the consultation. */
export const ConsultationInitialMessage = Schema.Struct({
  messageId: MessageId,
  text: Schema.String,
  openerThreadId: ThreadId,
  openerRunId: RunId,
  openerNodeId: NodeId,
});
export type ConsultationInitialMessage = typeof ConsultationInitialMessage.Type;

/** Added to the sender note of every message the opener sends to its consultation. */
export const CONSULTATION_MESSAGE_INSTRUCTION =
  "This is a consultation: answer that agent only by replying in this side chat. Message no thread, even if asked to pass something on: that agent sends what you agree. Edit no files and do not continue the main task.";
