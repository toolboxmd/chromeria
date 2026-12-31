import * as Schema from "effect/Schema";

import { MessageId, NodeId, RunId, ThreadId } from "./baseSchemas.ts";

/** Fork: consultations, side chats an agent opens on another thread (toolboxmd/chromeria#1601). */

/** Stored on the side chat's lineage; `parentThreadId` there is the consulted thread. */
export const ConsultationOpener = Schema.Struct({ openerThreadId: ThreadId });
export type ConsultationOpener = typeof ConsultationOpener.Type;

/** Stored on the opener's `thread_created` item. `threadId` is the consulted thread. */
export const ConsultationMark = Schema.Struct({ threadId: ThreadId });
export type ConsultationMark = typeof ConsultationMark.Type;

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
  "This is a consultation: answer that agent in this side chat, edit no files and do not continue the main task.";
