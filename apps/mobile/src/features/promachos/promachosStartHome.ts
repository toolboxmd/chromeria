import type { EnvironmentId, ScopedProjectRef } from "@t3tools/contracts";

/**
 * The home a new Promachos conversation starts in: prefers a connected environment so the composer
 * opens ready to send rather than queued on an offline cached machine.
 */
export function selectPromachosStartHome(
  homes: ReadonlyArray<ScopedProjectRef>,
  connectedEnvironmentIds: ReadonlyArray<EnvironmentId>,
): ScopedProjectRef | null {
  const connected = new Set(connectedEnvironmentIds);
  return homes.find((home) => connected.has(home.environmentId)) ?? homes[0] ?? null;
}
