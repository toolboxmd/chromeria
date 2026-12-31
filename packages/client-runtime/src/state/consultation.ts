import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { isConsultation } from "@t3tools/contracts/consultation";
import type {
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";

import type { EnvironmentThreadShell } from "./models.ts";

/** Fork: how clients present a consultation (toolboxmd/chromeria#1601). */

type ThreadCreatedItem = Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }>;

/** `unknown`: the side chat is not loaded, so only the fact that it was consulted is known. */
export type ConsultationLineState = "talking" | "failed" | "stopped" | "asked" | "unknown";

/** Each consultation keeps its own line, so it never joins the other created threads. */
export function isConsultationItem(
  item: OrchestrationV2TurnItem,
): item is ThreadCreatedItem & Required<Pick<ThreadCreatedItem, "consultation">> {
  return item.type === "thread_created" && item.consultation !== undefined;
}

export interface ConsultationLine {
  readonly consultedThreadId: ThreadId;
  /** The consulted thread's title when the consultation opened. */
  readonly consultedTitle: string | null;
  readonly sideChatId: ThreadId;
  readonly state: ConsultationLineState;
  /** Null while the side chat is not loaded, or its server does not count. */
  readonly messageCount: number | null;
  /** False once the side chat is deleted: the line stays, without its link. */
  readonly canOpen: boolean;
}

function consultationState(
  sideChat: Pick<OrchestrationV2ThreadShell, "status" | "activityRunStatus" | "activeRunId">,
): ConsultationLineState {
  if (sideChat.activeRunId !== null) return "talking";
  switch (sideChat.activityRunStatus ?? sideChat.status) {
    case "queued":
    case "preparing":
    case "starting":
    case "running":
    case "waiting":
      return "talking";
    case "failed":
      return "failed";
    case "interrupted":
    case "cancelled":
      return "stopped";
    case "idle":
    case "completed":
    case "rolled_back":
      return "asked";
  }
}

/** The opener's line for a consultation, or null for any other created thread. */
export function consultationLine(
  item: Pick<ThreadCreatedItem, "consultation" | "targetThreadId" | "title">,
  sideChat: OrchestrationV2ThreadShell | null,
  /** The server answered that the side chat no longer exists; a missing shell alone is not proof. */
  deleted = false,
): ConsultationLine | null {
  if (item.consultation === undefined) return null;
  const gone = deleted || (sideChat !== null && sideChat.deletedAt !== null);
  const loaded = gone ? null : sideChat;
  return {
    consultedThreadId: item.consultation.threadId,
    consultedTitle: item.title,
    sideChatId: item.targetThreadId,
    state: loaded === null ? "unknown" : consultationState(loaded),
    messageCount: loaded?.consultationMessageCount ?? null,
    canOpen: !gone,
  };
}

/** A consultation joins the consulted thread's side chat list only while it waits for the user. */
export function isListedSideChat(
  sideChat: Pick<
    EnvironmentThreadShell,
    "hasPendingApprovals" | "hasPendingUserInput" | "lineage" | "pendingSubagentRequest"
  >,
): boolean {
  return (
    !isConsultation(sideChat) ||
    sideChat.hasPendingApprovals ||
    sideChat.hasPendingUserInput ||
    sideChat.pendingSubagentRequest != null
  );
}
