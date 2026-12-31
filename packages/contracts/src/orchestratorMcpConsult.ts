import * as Schema from "effect/Schema";

import { RunId, ThreadId } from "./baseSchemas.ts";
import {
  OrchestratorMcpClientRequestId,
  OrchestratorMcpThreadSendInput,
} from "./orchestratorMcp.ts";

/** Fork: `t3_thread_consult`, an agent's side chat on another thread (toolboxmd/chromeria#1601). */

export const OrchestratorMcpThreadConsultInput = Schema.Struct({
  threadId: ThreadId.annotate({ description: "The thread to consult, on this environment." }),
  message: OrchestratorMcpThreadSendInput.fields.message,
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
});
export type OrchestratorMcpThreadConsultInput = typeof OrchestratorMcpThreadConsultInput.Type;

export const OrchestratorMcpThreadConsultResult = Schema.Struct({
  /** The side chat. */
  threadId: ThreadId,
  link: Schema.String,
  runId: RunId,
  consultedThreadId: ThreadId,
  next: Schema.String,
});
export type OrchestratorMcpThreadConsultResult = typeof OrchestratorMcpThreadConsultResult.Type;

export const orchestratorMcpConsultNext = (
  run: { readonly threadId: ThreadId; readonly runId: RunId },
  consultedThreadId: ThreadId | null,
) =>
  `Get the answer in this turn; nothing wakes you once it ends. Call \`t3_thread_wait\` with ${JSON.stringify(run)}, again while \`timedOut\` is true, however often that is. Then call \`t3_thread_read\` on this threadId and take only assistant messages with the \`runId\` the wait returned: the user may also write there. A run that ends failed, interrupted or cancelled gave no answer; say so instead of guessing one. To ask more, call \`t3_thread_send\` with this threadId and \`mode:"queue"\`, then wait for and read the \`runId\` it returns the same way. Only if the user asked you to agree on something with that thread, not just to ask it, and its agent agreed, send the outcome once yourself with \`t3_thread_send\` and ${JSON.stringify({ threadId: consultedThreadId, consultationThreadId: run.threadId })}. It cannot see this side chat, so write out every agreed point in full; "the rules I proposed" means nothing there.`;
