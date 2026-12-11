import type { ScopedProjectRef } from "@t3tools/contracts";

/**
 * Fork (promachos-mode): whether a thread's project is in the Promachos home, so the thread shows
 * as a Promachos chat. Clients and the server decide it here, from the home projects they know.
 */
export function isInPromachosHome(
  projectRef: ScopedProjectRef,
  homeRefs: ReadonlyArray<ScopedProjectRef>,
): boolean {
  return homeRefs.some(
    (ref) =>
      ref.environmentId === projectRef.environmentId && ref.projectId === projectRef.projectId,
  );
}
