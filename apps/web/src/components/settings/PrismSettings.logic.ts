import { ProjectId } from "@t3tools/contracts/baseSchemas";
import {
  PrismDelegateRole,
  overlayPrismRoleKits,
  type Color,
  type PrismRole,
  type PrismRoleKits,
  type PrismRunGroupRole,
  type PrismRoleKitsPatch,
  type PrismLane,
} from "@t3tools/contracts/prism";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  DEFAULT_SERVER_SETTINGS,
  type ProjectSettingsOverrides,
} from "@t3tools/contracts/settings";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { type M, mSource, msg } from "gt-react";
import { colorKey } from "./ColorPicker.logic";
import {
  isConnectedWithConfig,
  planScopedSettingsClear,
  planScopedSettingsPatch,
} from "./scopedSettings";

export function movePrismPreference<T extends Color>(
  models: readonly T[],
  index: number,
  direction: -1 | 1,
) {
  const destination = index + direction;
  if (index < 0 || index >= models.length || destination < 0 || destination >= models.length)
    return models;
  const next = [...models];
  [next[index], next[destination]] = [next[destination]!, next[index]!];
  return next;
}

export function movePrismInstanceFallback(
  fallbacks: readonly ProviderInstanceId[],
  index: number,
  direction: -1 | 1,
): readonly ProviderInstanceId[] {
  const destination = index + direction;
  if (
    index < 0 ||
    index >= fallbacks.length ||
    destination < 0 ||
    destination >= fallbacks.length
  ) {
    return fallbacks;
  }
  const next = [...fallbacks];
  [next[index], next[destination]] = [next[destination]!, next[index]!];
  return next;
}

export function addPrismInstanceFallback(
  fallbacks: readonly ProviderInstanceId[],
  instanceId: ProviderInstanceId,
  targetId: ProviderInstanceId,
): readonly ProviderInstanceId[] {
  if (targetId === instanceId || fallbacks.includes(targetId)) return fallbacks;
  return [...fallbacks, targetId];
}

export function removePrismInstanceFallback(
  fallbacks: readonly ProviderInstanceId[],
  index: number,
): readonly ProviderInstanceId[] {
  if (index < 0 || index >= fallbacks.length) return fallbacks;
  return fallbacks.filter((_, position) => position !== index);
}

export interface PrismInstanceFallbackEntry {
  readonly instanceId: ProviderInstanceId;
  readonly driverKind: string;
  readonly displayName: string;
  readonly enabled: boolean;
  readonly accentColor?: string | undefined;
  readonly acpRegistryAgentId?: string | undefined;
  readonly acpRegistryIconUrl?: string | undefined;
}

export interface PrismInstanceFallbackRow<
  Entry extends PrismInstanceFallbackEntry = PrismInstanceFallbackEntry,
> {
  readonly instanceId: ProviderInstanceId;
  readonly entry: Entry | undefined;
  readonly fallbacks: readonly ProviderInstanceId[];
  readonly availableTargets: readonly Entry[];
}

export function buildInstanceFallbackRows<Entry extends PrismInstanceFallbackEntry>(
  entries: readonly Entry[],
  savedFallbacks: Readonly<Record<string, readonly ProviderInstanceId[]>>,
): readonly PrismInstanceFallbackRow<Entry>[] {
  const enabledByDriver = new Map<string, Entry[]>();
  for (const entry of entries) {
    if (!entry.enabled) continue;
    const list = enabledByDriver.get(entry.driverKind);
    if (list) list.push(entry);
    else enabledByDriver.set(entry.driverKind, [entry]);
  }
  const seen = new Set<string>();
  const rows: PrismInstanceFallbackRow<Entry>[] = [];
  for (const entry of entries) {
    const fallbacks = Object.hasOwn(savedFallbacks, entry.instanceId)
      ? (savedFallbacks[entry.instanceId] ?? [])
      : [];
    const sameDriver = enabledByDriver.get(entry.driverKind) ?? [];
    if ((!entry.enabled || sameDriver.length < 2) && fallbacks.length === 0) continue;
    seen.add(entry.instanceId);
    rows.push({
      instanceId: entry.instanceId,
      entry,
      fallbacks,
      availableTargets: entry.enabled
        ? sameDriver.filter(
            (candidate) =>
              candidate.instanceId !== entry.instanceId &&
              !fallbacks.includes(candidate.instanceId),
          )
        : [],
    });
  }
  for (const [rawId, fallbacks] of Object.entries(savedFallbacks)) {
    if (seen.has(rawId) || fallbacks.length === 0) continue;
    rows.push({
      instanceId: rawId as ProviderInstanceId,
      entry: undefined,
      fallbacks,
      availableTargets: [],
    });
  }
  return rows;
}

/** A list row while editing; `entryId` keeps drag identity stable across saves. */
export type PrismDraftPreference = Color & { entryId: number };

const samePreference = (a: Color, b: Color) => colorKey(a) === colorKey(b);

/** Row ids only need to be unique within their list. */
export const nextPrismEntryId = (draft: readonly PrismDraftPreference[]) =>
  Math.max(-1, ...draft.map((entry) => entry.entryId)) + 1;

/**
 * Adopts the saved list into the draft. Returns the same draft when nothing differs, and
 * otherwise reuses the ids of matching rows so a landed save never remounts them.
 */
export function syncPrismDraft(
  draft: readonly PrismDraftPreference[],
  saved: readonly Color[],
): readonly PrismDraftPreference[] {
  if (
    draft.length === saved.length &&
    draft.every((entry, index) => samePreference(entry, saved[index]!))
  )
    return draft;
  const unused = [...draft];
  let nextEntryId = nextPrismEntryId(draft);
  return saved.map((model) => {
    const match = unused.findIndex((entry) => samePreference(entry, model));
    const entryId = match >= 0 ? unused.splice(match, 1)[0]!.entryId : nextEntryId++;
    return { ...model, entryId };
  });
}

/** One autosaved edit on the Prism page. */
export type PrismRoleUpdate =
  | { kind: "lane"; role: "worker"; lane: PrismLane; models: readonly Color[] }
  | {
      kind: "models";
      role: Exclude<PrismRole, "worker">;
      models: readonly Color[];
    }
  | { kind: "run"; role: PrismRunGroupRole; run: number };

function prismRolePatch(update: PrismRoleUpdate): PrismRoleKitsPatch {
  switch (update.kind) {
    case "lane":
      return { worker: { lanes: { [update.lane]: update.models } } };
    case "models":
      return { [update.role]: { models: update.models } };
    case "run":
      return { [update.role]: { run: update.run } };
  }
}

function applyPrismRoleUpdate(kits: PrismRoleKits, update: PrismRoleUpdate): PrismRoleKits {
  return overlayPrismRoleKits(kits, prismRolePatch(update));
}

/** Rewrite each project entry of a scoped write; environment writes pass through. */
function withProjectEntries(
  plan: ReturnType<typeof planScopedSettingsPatch>,
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  entry: (
    written: ProjectSettingsOverrides | null,
    stored: ProjectSettingsOverrides | undefined,
  ) => ProjectSettingsOverrides | null,
): ReturnType<typeof planScopedSettingsPatch> {
  return {
    ...plan,
    serverWrites: plan.serverWrites.map((write) => {
      const overrides = write.patch.projectSettingsOverrides;
      const settings = environments.find((env) => env.environmentId === write.environmentId)
        ?.serverConfig?.settings;
      if (!overrides || !settings) return write;
      return {
        ...write,
        patch: {
          ...write.patch,
          projectSettingsOverrides: Object.fromEntries(
            Object.entries(overrides).map(([id, written]) => [
              id,
              entry(written, settings.projectSettingsOverrides[ProjectId.make(id)]),
            ]),
          ),
        },
      };
    }),
  };
}

/**
 * Role kits must match across All environments, so a write waits until every selected one can
 * take it; the generic planner would skip unready environments and the barrier would see success.
 */
function unreadyAllEnvironmentsPlan(
  scope: Parameters<typeof planScopedSettingsPatch>[0],
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  m: M,
): ReturnType<typeof planScopedSettingsPatch> | null {
  if (scope.kind !== "all") return null;
  const unready = scope.environmentIds.flatMap((id) => {
    const environment = environments.find((candidate) => candidate.environmentId === id);
    if (!environment) return [id];
    return isConnectedWithConfig(environment) ? [] : [environment.label];
  });
  if (unready.length === 0) return null;
  const labels = unready.join(", ");
  return {
    serverWrites: [],
    clientPatch: {},
    hasClientWrite: false,
    unavailableReason: m(
      msg`Nothing was saved. These selected environments are not connected or are still loading settings: ${{ labels }}. Try again when they are ready, or select one environment.`,
    ),
  };
}

/** One role edit; a project override stores only the edited role field or lane. */
export function planPrismRolePatch(
  scope: Parameters<typeof planScopedSettingsPatch>[0],
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  update: PrismRoleUpdate,
  m: M = mSource,
): ReturnType<typeof planScopedSettingsPatch> {
  const unready = unreadyAllEnvironmentsPlan(scope, environments, m);
  if (unready) return unready;
  const patch = prismRolePatch(update);
  // The generic planner completes object values from the effective kits;
  // a project's Prism override keeps only what it set.
  return withProjectEntries(
    planScopedSettingsPatch(scope, environments, { prismRoles: patch }, undefined, m),
    environments,
    (written, stored) =>
      written && {
        ...written,
        prismRoles: overlayPrismRoleKits(stored?.prismRoles ?? {}, patch),
      },
  );
}

/** Reset only the kits owned by this page, preserving every other setting. */
export function planPrismKitsReset(
  scope: Parameters<typeof planScopedSettingsPatch>[0],
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  roles: readonly PrismRole[],
  m: M = mSource,
): ReturnType<typeof planScopedSettingsPatch> {
  if (scope.kind !== "project" && scope.kind !== "checkout") {
    return (
      unreadyAllEnvironmentsPlan(scope, environments, m) ??
      planScopedSettingsPatch(
        scope,
        environments,
        {
          prismRoles: Object.fromEntries(
            roles.map((role) => [role, DEFAULT_SERVER_SETTINGS.prismRoles[role]]),
          ),
        },
        undefined,
        m,
      )
    );
  }
  return withProjectEntries(
    planScopedSettingsClear(scope, environments, ["prismRoles"], undefined, m),
    environments,
    (written, stored) => {
      const prismRoles = Object.fromEntries(
        Object.entries(stored?.prismRoles ?? {}).filter(
          ([role]) => !roles.some((owned) => owned === role),
        ),
      );
      const entry = { ...written, ...(Object.keys(prismRoles).length ? { prismRoles } : {}) };
      return Object.keys(entry).length ? entry : null;
    },
  );
}

export function planPrismRolesReset(
  scope: Parameters<typeof planScopedSettingsPatch>[0],
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  m: M = mSource,
): ReturnType<typeof planScopedSettingsPatch> {
  return planPrismKitsReset(scope, environments, PrismDelegateRole.literals, m);
}

export function planPrismInstanceFallbacksPatch(
  scope: Parameters<typeof planScopedSettingsPatch>[0],
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  instanceId: ProviderInstanceId,
  fallbacks: readonly ProviderInstanceId[],
  m: M = mSource,
): ReturnType<typeof planScopedSettingsPatch> {
  if (scope.kind === "all" && scope.environmentIds.length > 1) {
    return {
      serverWrites: [],
      clientPatch: {},
      hasClientWrite: false,
      unavailableReason: m(msg("Select a specific environment to edit instance fallbacks.")),
    };
  }
  return planScopedSettingsPatch(
    scope,
    environments,
    { prismInstanceFallbacks: { [instanceId]: fallbacks } },
    undefined,
    m,
  );
}

export type PrismWriteExpectation =
  | PrismRoleUpdate
  | { kind: "inherit"; roles?: readonly PrismRole[] }
  | {
      kind: "instanceFallbacks";
      instanceId: ProviderInstanceId;
      fallbacks: readonly ProviderInstanceId[];
    };

/** A successful RPC is not enough: wait for the streamed settings before building another override. */
export function prismWriteObserved(
  plan: ReturnType<typeof planScopedSettingsPatch>,
  environments: Parameters<typeof planScopedSettingsPatch>[1],
  expectation: PrismWriteExpectation,
  atReceipt?: Parameters<typeof planScopedSettingsPatch>[1],
) {
  return plan.serverWrites.every((write) => {
    const settings = environments.find((env) => env.environmentId === write.environmentId)
      ?.serverConfig?.settings;
    if (!settings) return false;
    // Only a broadcast after the receipt can supersede an update missed while unmounted.
    const before = atReceipt?.find((env) => env.environmentId === write.environmentId)?.serverConfig
      ?.settings;
    if (before && settings !== before) return true;
    if (expectation.kind === "instanceFallbacks") {
      const actual = settings.prismInstanceFallbacks[expectation.instanceId] ?? [];
      return JSON.stringify(actual) === JSON.stringify(expectation.fallbacks);
    }
    const projectIds = Object.keys(write.patch.projectSettingsOverrides ?? {});
    if (expectation.kind === "inherit") {
      const roles = expectation.roles ?? PrismDelegateRole.literals;
      return projectIds.length
        ? projectIds.every((id) =>
            roles.every(
              (role) =>
                settings.projectSettingsOverrides[ProjectId.make(id)]?.prismRoles?.[role] ===
                undefined,
            ),
          )
        : roles.every(
            (role) =>
              JSON.stringify(settings.prismRoles[role]) ===
              JSON.stringify(DEFAULT_SERVER_SETTINGS.prismRoles[role]),
          );
    }
    const effective = projectIds.length
      ? projectIds.map((id) => resolveProjectSettings(settings, ProjectId.make(id)).settings)
      : [settings];
    return effective.every(
      (target) =>
        JSON.stringify(target.prismRoles[expectation.role]) ===
        JSON.stringify(applyPrismRoleUpdate(target.prismRoles, expectation)[expectation.role]),
    );
  });
}
