import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2AppThread } from "@t3tools/contracts/orchestrationV2";

/** Whether a thread is the Promachos's: stamped as his, or any chat in his home project. */
export const isPromachosThread = (
  thread: Pick<OrchestrationV2AppThread, "prismRole" | "projectId">,
  promachosHome: ProjectId | null,
): boolean =>
  thread.prismRole === "promachos" ||
  (promachosHome !== null && thread.projectId === promachosHome);
