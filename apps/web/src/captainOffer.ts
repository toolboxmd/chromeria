import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ServerSettings } from "@t3tools/contracts/settings";

/**
 * Whether a thread of this project may be a captain: not in the Promachos home, and not a bare one,
 * which has no T3 Code tools. A draft keeps its choice, so what it shows and sends both ask here.
 */
export function offersCaptain(
  settings: Pick<ServerSettings, "captainsEnabled" | "promachosHome"> | undefined,
  projectId: ProjectId | undefined,
  bare = false,
): boolean {
  return settings?.captainsEnabled === true && settings.promachosHome !== projectId && !bare;
}
