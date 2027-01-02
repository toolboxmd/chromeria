import type { HostResourcesSnapshot } from "@t3tools/contracts/resourceTelemetry";
import type { AutoBalanceSettings, ServerSettingsPatch } from "@t3tools/contracts/settings";

/** Callers supply only connected machines hosting the project and selected provider. */
export function chooseLoadBalancedEnvironment(
  candidates: ReadonlyArray<{
    environmentId: string;
    resources: HostResourcesSnapshot | null;
    /** Client receipt time avoids comparing clocks on different machines. */
    receivedAt?: number;
    weight: number;
    /** The environment descriptor's `alwaysOn`. */
    alwaysOn?: boolean | undefined;
  }>,
  now: number,
): string | null {
  let selected: string | null = null;
  let bestScore = 0;
  // A machine that is often offline can leave in the middle of the work it is given.
  let selectedStays = false;
  for (const { environmentId, resources, receivedAt, weight, alwaysOn } of candidates) {
    const sampledAt = receivedAt ?? resources?.sampledAt ?? 0;
    if (
      !resources ||
      !Number.isFinite(weight) ||
      weight <= 0 ||
      now - sampledAt > 15_000 ||
      sampledAt > now + 5_000 ||
      resources.cpuUtilization === null ||
      resources.cpuUtilization >= 0.95 ||
      resources.totalMemoryBytes <= 0 ||
      resources.cpuCount <= 0
    ) {
      continue;
    }
    if (resources.availableMemoryBytes <= resources.totalMemoryBytes * 0.05) continue;
    // Free memory in GiB, on a log scale so a large machine's memory cannot outweigh a busy CPU.
    const memoryAvailable = Math.log1p(resources.availableMemoryBytes / 1024 ** 3);
    // Above linear so a preferred machine keeps winning over a larger idle one.
    const score =
      weight ** 1.5 * resources.cpuCount * (1 - resources.cpuUtilization) * memoryAvailable;
    const stays = alwaysOn !== false;
    if (stays === selectedStays ? score > bestScore : stays) {
      selected = environmentId;
      bestScore = score;
      selectedStays = stays;
    }
  }
  return selected;
}

/** Moves a client's own Auto balance onto its server once; default choices claim nothing. */
export function autoBalanceMigrationPatch(
  server: AutoBalanceSettings | null,
  legacy: AutoBalanceSettings,
): ServerSettingsPatch | null {
  return server === null && (legacy.enabled || Object.keys(legacy.weights).length > 0)
    ? { migrateAutoBalance: legacy }
    : null;
}

/**
 * The Auto balance a client acts on: its own with no primary server, the primary's once known
 * (its own until the primary has one), and off while the primary's is unknown.
 */
export function resolveAutoBalance(input: {
  readonly hasPrimary: boolean;
  /** Undefined until the primary's settings arrive; null when it has never been set. */
  readonly primary: AutoBalanceSettings | null | undefined;
  readonly legacy: AutoBalanceSettings;
}): { readonly autoBalance: AutoBalanceSettings; readonly ready: boolean } {
  if (!input.hasPrimary) return { autoBalance: input.legacy, ready: true };
  if (input.primary === undefined)
    return { autoBalance: { enabled: false, weights: {} }, ready: false };
  return { autoBalance: input.primary ?? input.legacy, ready: true };
}
