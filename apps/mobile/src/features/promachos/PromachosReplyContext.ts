import type { AssistantCitation } from "@t3tools/contracts/assistantCitations";
import { createContext } from "react";

/** Starts a reply to one bubble of the thread on screen; null where a reply cannot be written. */
export const PromachosReplyContext = createContext<((citation: AssistantCitation) => void) | null>(
  null,
);

/** The thread on screen, whose own quotes scroll to their message when tapped. */
export const PromachosQuoteThreadContext = createContext<Pick<
  AssistantCitation,
  "environmentId" | "threadId"
> | null>(null);
