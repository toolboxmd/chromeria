import { colorModelSelection, invalidOptionSelections } from "./modelOptions.ts";
import { codexCreditAdmission, READ_BOUND, type CodexCreditAdmission } from "./CodexCredits.ts";
import {
  checkLocalCapacity,
  openCodeUpstreamPrefix,
  type LocalCapacityProbeResult,
} from "./LocalCapacity.ts";
import { unsupportedBare } from "@t3tools/provider-core/server/bareLaunch";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  OrchestratorMcpFailure,
  type OrchestratorMcpTaskRole,
} from "@t3tools/contracts/orchestratorMcp";
import {
  DEFAULT_PRISM_LANE,
  isPrismRunGroupRole,
  prismRoleModels,
  resolveFallbackInstanceChain,
  type PrismDelegateRole,
  type PrismLane,
  type PrismRole,
  type PrismRoleKits,
} from "@t3tools/contracts/prism";
import { isProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import { resolveProjectProviderInstanceEnabled } from "@t3tools/contracts/settings";
import { firstListedModel, replaceHiddenModel } from "@t3tools/shared/listedModels";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import {
  aheadOfPaceUsageWindow,
  exhaustedUsageWindow,
  resolveNewThreadModelSelection,
} from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  blockingUsageLimitFailures,
  clearRefilled,
  failureCoversModel,
  initializeResetRedemptions,
  limitRestarted,
  limitShowsRoom,
  type UsageLimitFailure,
} from "./ResetRedemptions.ts";

/**
 * The model a launch outside any thread inherits: the project's effective default, as the
 * composer picks it. `t3_thread_launch` and a linked environment's Run group read share it.
 */
export const projectDefaultSelection = Effect.fn("Prism.projectDefaultSelection")(function* (
  projectId: ProjectId,
  settings: NonNullable<Parameters<typeof resolveNewThreadModelSelection>[0]["settings"]>,
  workspaceRoot?: string,
) {
  const providers = yield* (yield* ProviderRegistry.ProviderRegistry).getProviders;
  // A model turned off in the model list is replaced, as in the composer.
  const defaultSelection =
    replaceHiddenModel({ settings, providers }, projectId, settings.defaultModelSelection) ??
    firstListedModel({ settings, providers }, projectId, null);
  if (defaultSelection !== null && defaultSelection !== undefined) {
    const driverForInstance = (instanceId: ProviderInstanceId) =>
      providers.find((entry) => entry.instanceId === instanceId)?.driver ??
      settings.providerInstances[instanceId]?.driver ??
      (isProviderDriverKind(instanceId) ? instanceId : undefined);
    const defaultDriver = driverForInstance(defaultSelection.instanceId);
    const hasInstanceFallbacks =
      defaultDriver !== undefined &&
      resolveFallbackInstanceChain(
        defaultSelection.instanceId,
        settings.prismInstanceFallbacks,
        (targetId) => driverForInstance(targetId) === defaultDriver,
      ).length > 0;
    if (hasInstanceFallbacks) {
      return defaultSelection;
    }
  }
  return (
    resolveNewThreadModelSelection({
      defaultSelection,
      fallbackSelection: replaceHiddenModel(
        { settings, providers },
        projectId,
        settings.fallbackModelSelection,
      ),
      providers,
      settings,
      projectId,
      workspaceRoot,
      now: DateTime.toEpochMillis(yield* DateTime.now),
    }).selection ?? undefined
  );
});

function withWorkspaceCatalog(
  provider: ServerProvider,
  workspaceRoot: string | undefined,
): ServerProvider {
  if (workspaceRoot === undefined) return provider;
  const models = provider.workspaceSnapshots?.find(
    (snapshot) => snapshot.cwd === workspaceRoot,
  )?.models;
  return models === undefined ? provider : { ...provider, models };
}

function isColdWorkspaceCatalog(
  provider: ServerProvider | undefined,
  workspaceRoot: string | undefined,
): workspaceRoot is string {
  if (provider === undefined || workspaceRoot === undefined) return false;
  const snapshot = provider.workspaceSnapshots?.find((entry) => entry.cwd === workspaceRoot);
  return snapshot === undefined || snapshot.modelsPending === true;
}

function scanWorkspaceSnapshot(
  registry: ProviderRegistry.ProviderRegistry["Service"],
  instanceId: ProviderInstanceId,
  cwd: string,
  scanCwd?: string,
): Effect.Effect<ReadonlyArray<ServerProvider> | undefined> {
  if (typeof registry.refreshWorkspaceSnapshot !== "function") {
    return Effect.undefined;
  }
  return Effect.suspend(() =>
    registry.refreshWorkspaceSnapshot({
      instanceId,
      cwd,
      ...(scanCwd !== undefined ? { scanCwd } : {}),
    }),
  ).pipe(Effect.catchCause(() => Effect.undefined));
}

function findProviderModel(
  provider: ServerProvider | undefined,
  model: string,
  options?: { readonly exactSlugOnly?: boolean },
) {
  if (!provider) return undefined;
  const exact = provider.models.find((candidate) => candidate.slug === model);
  if (exact || options?.exactSlugOnly) return exact;
  const normalized = model.toLowerCase();
  return provider.models.find((candidate) =>
    candidate.aliases?.some((alias) => alias.toLowerCase() === normalized),
  );
}

function isProviderLaunchEligible(
  provider: ServerProvider | undefined,
): provider is ServerProvider {
  return (
    provider !== undefined &&
    provider.enabled &&
    provider.installed &&
    isProviderAvailable(provider) &&
    provider.status !== "error" &&
    provider.status !== "disabled" &&
    provider.auth.status !== "unauthenticated"
  );
}

/** Native launch callers validate adapter admission before creating a thread/run. */
export const validateLaunchSelection = Effect.fn("Prism.validateLaunchSelection")(function* (
  selection: ModelSelection,
  bare?: boolean,
  workspaceRoot?: string,
  workspaceScanCwd?: string,
) {
  const adapters = yield* ProviderAdapterRegistryV2;
  if (!(yield* adapters.list()).includes(selection.instanceId))
    return yield* new OrchestratorMcpFailure({
      code: "provider_unavailable",
      message: `No V2 provider adapter is registered for ${selection.instanceId}.`,
    });
  if (bare) {
    const adapter = yield* adapters.get(selection.instanceId).pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
          new OrchestratorMcpFailure({
            code: "provider_unavailable",
            message: "Bare adapter unavailable.",
          }),
      ),
    );
    const support =
      adapter.bareSupport === undefined
        ? unsupportedBare(adapter.driver)
        : yield* adapter.bareSupport;
    if (!support.supported)
      return yield* new OrchestratorMcpFailure({
        code: "provider_unavailable",
        message: support.reason,
      });
  }
  const registry = yield* ProviderRegistry.ProviderRegistry;
  let rawProvider = (yield* registry.getProviders).find(
    (candidate) => candidate.instanceId === selection.instanceId,
  );
  let provider =
    rawProvider === undefined ? undefined : withWorkspaceCatalog(rawProvider, workspaceRoot);
  // An unattended caller can retain a stale unavailable snapshot after a provider is repaired.
  if (!isProviderLaunchEligible(provider)) {
    rawProvider = (yield* registry.refreshInstance(selection.instanceId)).find(
      (candidate) => candidate.instanceId === selection.instanceId,
    );
    provider =
      rawProvider === undefined ? undefined : withWorkspaceCatalog(rawProvider, workspaceRoot);
  }
  if (!isProviderLaunchEligible(provider))
    return yield* new OrchestratorMcpFailure({
      code: "provider_unavailable",
      message: `Provider ${selection.instanceId} is unavailable for launch.`,
    });
  if (isColdWorkspaceCatalog(rawProvider, workspaceRoot)) {
    const scanned = yield* scanWorkspaceSnapshot(
      registry,
      selection.instanceId,
      workspaceRoot,
      workspaceScanCwd,
    );
    if (scanned !== undefined) {
      rawProvider = scanned.find((candidate) => candidate.instanceId === selection.instanceId);
      provider =
        rawProvider === undefined ? undefined : withWorkspaceCatalog(rawProvider, workspaceRoot);
      if (!isProviderLaunchEligible(provider))
        return yield* new OrchestratorMcpFailure({
          code: "provider_unavailable",
          message: `Provider ${selection.instanceId} is unavailable for launch.`,
        });
    }
  }
  const model = findProviderModel(provider, selection.model);
  if (!model)
    return yield* new OrchestratorMcpFailure({
      code: "model_unavailable",
      message: `Model ${selection.model} is not advertised by provider ${selection.instanceId}.`,
    });
  const invalid = invalidOptionSelections(
    selection.options ?? [],
    model.capabilities?.optionDescriptors,
  );
  if (invalid.length > 0)
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: `Model ${model.slug} on provider ${selection.instanceId} rejected options: ${invalid.join(" ")}`,
    });
  return { ...selection, model: model.slug };
});

export function delegatedPrismRole(role?: OrchestratorMcpTaskRole): PrismDelegateRole {
  switch (role) {
    case "review":
      return "reviewer";
    case "research":
      return "researcher";
    case "design":
      return "designer";
    default:
      return "worker";
  }
}

/** Why the provider cannot take work now, or undefined when it has headroom. */
function usageBlock(
  provider: ServerProvider,
  failures: ReadonlyArray<UsageLimitFailure>,
  now: number,
  model: string,
  exactSlugOnly?: boolean,
) {
  // Model-scoped windows list slugs; a Color may name the model by an alias.
  const slug =
    findProviderModel(provider, model, exactSlugOnly ? { exactSlugOnly: true } : undefined)?.slug ??
    model;
  const balance = failures.find(
    (f) => f.provider_instance_id === provider.instanceId && f.reset_at === null,
  );
  if (balance)
    return `run ${balance.run_id} exhausted the Grok usage balance (402) at ${balance.failed_at}`;
  const window = exhaustedUsageWindow(provider, now, slug);
  if (window)
    return `${window.label} usage window is exhausted ${window.resetsAt ? `until ${window.resetsAt}` : "with no reported reset"}`;
  const failure = failures
    .filter(
      (f) =>
        f.provider_instance_id === provider.instanceId &&
        failureCoversModel(provider.driver, f, slug),
    )
    .reduce<UsageLimitFailure | undefined>(
      (latest, f) =>
        latest === undefined || Date.parse(f.reset_at ?? "") > Date.parse(latest.reset_at ?? "")
          ? f
          : latest,
      undefined,
    );
  return failure
    ? `run ${failure.run_id} hit a usage limit at ${failure.failed_at}, blocked until ${failure.reset_at}`
    : undefined;
}

function isAheadOfPace(
  provider: ServerProvider,
  now: number,
  model: string,
  exactSlugOnly?: boolean,
): boolean {
  const slug =
    findProviderModel(provider, model, exactSlugOnly ? { exactSlugOnly: true } : undefined)?.slug ??
    model;
  return aheadOfPaceUsageWindow(provider, now, slug) !== undefined;
}

export class PrismService extends Context.Service<
  PrismService,
  {
    readonly resolve: (input: {
      readonly bare?: boolean | undefined;
      readonly projectId: ProjectId;
      /** Destination project whose provider enablement applies (defaults to `projectId`). */
      readonly targetProjectId?: ProjectId | undefined;
      /** Active workspace root used to project workspace-scoped provider catalogs. */
      readonly workspaceRoot?: string | undefined;
      /** Physical directory to scan when `workspaceRoot` is a logical cache key (e.g. a removed managed worktree). */
      readonly workspaceScanCwd?: string | undefined;
      readonly role: PrismRole;
      readonly lane?: PrismLane | undefined;
      readonly explicit?: ModelSelection | undefined;
      readonly inherited?: ModelSelection | undefined;
      readonly validate?:
        | ((
            selection: ModelSelection,
            source: PrismSelectionSource,
          ) => Effect.Effect<ModelSelection, OrchestratorMcpFailure>)
        | undefined;
      /**
       * How many Colors to start, for a Run group: the first that many that
       * can start, in list order. Defaults to 1; an explicit selection is one.
       */
      readonly count?: number | undefined;
      /**
       * Reserve local inference capacity leases until the caller commits or aborts launch.
       * Only launching callers pass `true`; read-only previews keep the default `false`.
       */
      readonly reserve?: boolean | undefined;
    }) => Effect.Effect<
      {
        readonly modelSelection: ModelSelection;
        /** `modelSelection` first, then any further Colors `count` asked for. */
        readonly modelSelections: readonly [ModelSelection, ...Array<ModelSelection>];
        /** Idempotent handle releasing any local-capacity leases acquired when `reserve: true`. */
        readonly release: Effect.Effect<void>;
      },
      OrchestratorMcpFailure
    >;
    /** The role's Run: how many Colors one delegation starts. Always 1 for roles that change things. */
    readonly run: (input: {
      readonly projectId: ProjectId;
      readonly role: PrismRole;
    }) => Effect.Effect<number, OrchestratorMcpFailure>;
  }
>()("t3/prism/PrismService") {}

function roleRun(kits: PrismRoleKits, role: PrismRole): number {
  return isPrismRunGroupRole(role) ? kits[role].run : 1;
}

/**
 * Where a selection came from: two sources can name the same model. On `failover` another
 * instance took over the inherited one.
 */
export type PrismSelectionSource =
  | "explicit"
  | "color"
  | "inherited"
  | "failover"
  | "projectFallback";

export function prismSelectionKey(selection: ModelSelection): string {
  const options = [...(selection.options ?? [])]
    .toSorted((a, b) => a.id.localeCompare(b.id))
    .map((option) => [option.id, option.value]);
  return JSON.stringify([selection.instanceId, selection.model, options]);
}

const make = Effect.gen(function* () {
  yield* Effect.orDie(initializeResetRedemptions);
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const sql = yield* SqlClient.SqlClient;
  const readPrismSettings = (projectId: ProjectId) =>
    settings.getSettings.pipe(
      Effect.mapError(
        () =>
          // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to read Prism settings.",
          }),
      ),
      Effect.map((saved) => ({
        saved,
        kits: resolveProjectSettings(saved, projectId).settings.prismRoles,
        fallbacks: saved.prismInstanceFallbacks,
      })),
    );
  const run: PrismService["Service"]["run"] = (input) =>
    readPrismSettings(input.projectId).pipe(Effect.map(({ kits }) => roleRun(kits, input.role)));
  const resolve: PrismService["Service"]["resolve"] = Effect.fn("PrismService.resolve")(
    function* (input) {
      const { saved, kits, fallbacks } = yield* readPrismSettings(input.projectId);
      const ui = input.lane === "ui";
      if (input.lane !== undefined && input.role !== "worker")
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `The ${input.lane} lane is only for the worker role.`,
        });
      // Callers can pass an inherited model as an explicit target.
      const restricted = ui
        ? "worker's ui lane"
        : input.role === "writer"
          ? "writer role"
          : undefined;
      const driverForInstance = (
        snapshot: readonly ServerProvider[],
        instanceId: ProviderInstanceId,
      ) =>
        snapshot.find((p) => p.instanceId === instanceId)?.driver ??
        saved.providerInstances[instanceId]?.driver ??
        (isProviderDriverKind(instanceId) ? instanceId : undefined);
      const sameDriver = (snapshot: readonly ServerProvider[], sourceId: ProviderInstanceId) => {
        const driver = driverForInstance(snapshot, sourceId);
        return (targetId: ProviderInstanceId) =>
          driver !== undefined && driverForInstance(snapshot, targetId) === driver;
      };
      const projectProvider = (provider: ServerProvider | undefined) =>
        provider === undefined ? undefined : withWorkspaceCatalog(provider, input.workspaceRoot);
      const preferences = prismRoleModels(kits, input.role, input.lane ?? DEFAULT_PRISM_LANE);
      if (input.explicit !== undefined) {
        const explicit = input.explicit;
        const modelSelection = input.validate
          ? yield* input.validate(explicit, "explicit")
          : explicit;
        const providers = restricted
          ? (yield* registry.getProviders).map((p) => withWorkspaceCatalog(p, input.workspaceRoot))
          : [];
        // A Color may name a model by an alias of the slug a selection carries.
        const isConfiguredColor = (selection: ModelSelection) =>
          preferences.some((color) => {
            if (
              color.instanceId !== selection.instanceId &&
              !resolveFallbackInstanceChain(
                color.instanceId,
                fallbacks,
                sameDriver(providers, color.instanceId),
              ).includes(selection.instanceId)
            )
              return false;
            const primaryMatch = findProviderModel(
              providers.find((p) => p.instanceId === color.instanceId),
              color.model,
            );
            const selectionProvider = providers.find((p) => p.instanceId === selection.instanceId);
            const expectedSlug =
              primaryMatch !== undefined
                ? primaryMatch.slug
                : (findProviderModel(selectionProvider, color.model)?.slug ?? color.model);
            const selectionSlug =
              findProviderModel(selectionProvider, selection.model)?.slug ?? selection.model;
            return expectedSlug === selectionSlug;
          });
        if (restricted && !isConfiguredColor(explicit) && !isConfiguredColor(modelSelection))
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `${modelSelection.instanceId}/${modelSelection.model} is not one of the ${restricted} Colors. Omit the model to use them.`,
          });
        return { modelSelection, modelSelections: [modelSelection], release: Effect.void };
      }
      let rawProviders = yield* registry.getProviders;
      if (restricted && preferences.length === 0)
        return yield* new OrchestratorMcpFailure({
          code: "provider_unavailable",
          message: `The ${restricted} has no Colors. Add one in Settings > Prism.`,
        });
      const instant = yield* DateTime.now;
      const now = DateTime.toEpochMillis(instant);
      // Recovery preferences and stopping a child do not restore its subscription capacity.
      // A reset the owner redeemed in Chromeria voids the failures that blocked then.
      const recorded = yield* blockingUsageLimitFailures(instant).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "Unable to read known provider capacity limits.",
            }),
        ),
      );
      let failures = recorded.filter((f) => {
        const provider = rawProviders.find((p) => p.instanceId === f.provider_instance_id);
        return f.reset_at === null
          ? provider?.driver === f.driver && !limitShowsRoom(provider, f, now)
          : !limitRestarted(provider, f);
      });
      const projectSettings = resolveProjectSettings(saved, input.projectId).settings;
      const projectFallback =
        preferences.length === 0 &&
        input.inherited !== undefined &&
        projectSettings.defaultModelSelection !== null &&
        projectSettings.fallbackModelSelection !== null &&
        prismSelectionKey(input.inherited) ===
          prismSelectionKey(projectSettings.defaultModelSelection) &&
        prismSelectionKey(projectSettings.fallbackModelSelection) !==
          prismSelectionKey(input.inherited)
          ? projectSettings.fallbackModelSelection
          : undefined;
      const candidates =
        preferences.length > 0
          ? preferences
          : input.inherited
            ? projectFallback !== undefined
              ? [input.inherited, projectFallback]
              : [input.inherited]
            : [];
      const count = Math.max(1, input.count ?? 1);
      const started: Array<ModelSelection> = [];
      const startedKeys = new Set<string>();
      const skipped: Array<string> = [];
      // One credit decision per provider snapshot for this call; nothing outlives it.
      const creditAdmissions = new Map<ServerProvider, CodexCreditAdmission>();
      const skip = (candidate: ModelSelection, reason: string) =>
        skipped.push(`${candidate.instanceId}/${candidate.model}: ${reason}`);
      const enablementProjectId = input.targetProjectId ?? input.projectId;
      const satisfiedCandidates = new Set<number>();
      const paceDeferredAttempts = new Set<string>();
      const localBusyDeferredAttempts = new Set<string>();
      const creditDeferredAttempts = new Set<string>();
      const localProbeCache = new Map<string, LocalCapacityProbeResult>();
      const acquiredLeases: Array<Effect.Effect<void>> = [];
      const releaseLeases = Effect.forEach(acquiredLeases, (release) => release, {
        discard: true,
      });
      // Pass 1 prefers within-pace Colors; pass 2 tries ahead-of-pace plan-quota Colors;
      // pass 3 falls back to busy local Colors before pass 4 spends paid credits.
      return yield* Effect.gen(function* () {
        for (const pass of ["onPace", "aheadOfPace", "localBusy", "credits"] as const) {
          if (started.length >= count) break;
          if (pass === "aheadOfPace" && paceDeferredAttempts.size === 0) continue;
          if (pass === "localBusy" && localBusyDeferredAttempts.size === 0) continue;
          if (pass === "credits" && creditDeferredAttempts.size === 0) break;
          for (const [candidateIndex, candidate] of candidates.entries()) {
            if (started.length >= count) break;
            if (satisfiedCandidates.has(candidateIndex)) continue;
            // Project fallback only applies when the inherited default and its instance chain all fail.
            if (candidate === projectFallback && started.length > 0) break;
            const primaryProvider = projectProvider(
              rawProviders.find((p) => p.instanceId === candidate.instanceId),
            );
            const primaryMatch = findProviderModel(primaryProvider, candidate.model);
            const resolvedSourceModel = primaryMatch?.slug ?? candidate.model;
            const attemptInstanceIds = [
              candidate.instanceId,
              ...resolveFallbackInstanceChain(
                candidate.instanceId,
                fallbacks,
                sameDriver(rawProviders, candidate.instanceId),
              ),
            ];
            for (const attemptInstanceId of attemptInstanceIds) {
              const attemptKey = `${candidateIndex}:${attemptInstanceId}`;
              if (pass === "aheadOfPace" && !paceDeferredAttempts.has(attemptKey)) continue;
              if (pass === "localBusy" && !localBusyDeferredAttempts.has(attemptKey)) continue;
              if (pass === "credits" && !creditDeferredAttempts.has(attemptKey)) continue;
              const isFallback = attemptInstanceId !== candidate.instanceId;
              const exactSlugOnly = isFallback && primaryMatch !== undefined;
              const attempt = isFallback
                ? { ...candidate, instanceId: attemptInstanceId, model: resolvedSourceModel }
                : candidate;
              let rawProvider = rawProviders.find((p) => p.instanceId === attempt.instanceId);
              let provider = projectProvider(rawProvider);
              if (!rawProvider || !provider?.enabled) {
                skip(attempt, provider ? "provider is disabled" : "provider is not configured");
                continue;
              }
              const projectOverride =
                saved.projectSettingsOverrides[enablementProjectId]?.providerInstances?.[
                  attempt.instanceId
                ]?.enabled;
              const projectEnabled =
                projectOverride !== undefined
                  ? projectOverride
                  : Object.hasOwn(saved.providerInstances, attempt.instanceId)
                    ? resolveProjectProviderInstanceEnabled(
                        saved,
                        enablementProjectId,
                        attempt.instanceId,
                      )
                    : provider.enabled;
              if (!projectEnabled) {
                skip(attempt, "provider is disabled for this project");
                continue;
              }
              const { driver } = provider;
              const showRoom = failures.filter(
                (f) =>
                  f.provider_instance_id === attempt.instanceId &&
                  failureCoversModel(driver, f, attempt.model) &&
                  (f.reset_at === null || limitShowsRoom(provider, f, now)),
              );
              if (showRoom.length > 0) {
                // A slow check outlives this decision and clears the limit for the next one.
                const clearing = yield* clearRefilled(
                  showRoom,
                  registry.refreshUsageLimits(attempt.instanceId).pipe(
                    Effect.andThen(registry.getProviders),
                    Effect.map((all) => all.find((p) => p.instanceId === attempt.instanceId)),
                  ),
                ).pipe(
                  Effect.provideService(SqlClient.SqlClient, sql),
                  Effect.catchCause((cause) =>
                    Effect.logWarning("Prism could not check a refilled usage limit.", {
                      cause,
                    }).pipe(Effect.as<ReadonlyArray<UsageLimitFailure>>([])),
                  ),
                  Effect.forkDetach,
                );
                const cleared = Option.getOrElse(
                  yield* Fiber.join(clearing).pipe(Effect.timeoutOption(READ_BOUND)),
                  (): ReadonlyArray<UsageLimitFailure> => [],
                );
                failures = failures.filter((f) => !cleared.includes(f));
                rawProviders = yield* registry.getProviders;
                rawProvider =
                  rawProviders.find((p) => p.instanceId === attempt.instanceId) ?? rawProvider;
                provider = projectProvider(rawProvider) ?? provider;
              }
              const block = usageBlock(provider, failures, now, attempt.model, exactSlugOnly);
              if (block !== undefined) {
                // No credit check for an unavailable instance or an unadvertised model.
                const mayUseCredits =
                  provider.availability !== "unavailable" &&
                  findProviderModel(provider, attempt.model, { exactSlugOnly }) !== undefined;
                const credits: CodexCreditAdmission = mayUseCredits
                  ? (creditAdmissions.get(rawProvider) ??
                    (yield* codexCreditAdmission(provider, now, settings.getSettings, failures)))
                  : { admitted: false };
                if (mayUseCredits) creditAdmissions.set(rawProvider, credits);
                if (!credits.admitted) {
                  skip(
                    attempt,
                    credits.reason ? `${block}; credits cannot cover it: ${credits.reason}` : block,
                  );
                  continue;
                }
                if (
                  pass !== "credits" &&
                  (paceDeferredAttempts.size > 0 || localBusyDeferredAttempts.size > 0)
                ) {
                  creditDeferredAttempts.add(attemptKey);
                  continue;
                }
              }
              if (
                pass === "onPace" &&
                block === undefined &&
                isAheadOfPace(provider, now, attempt.model, exactSlugOnly)
              ) {
                paceDeferredAttempts.add(attemptKey);
                continue;
              }
              // A validator can re-probe stale unavailable snapshots before refusing the candidate.
              const rechecking =
                provider.availability === "unavailable" && input.validate !== undefined;
              if (provider.availability === "unavailable" && !rechecking) {
                skip(attempt, "provider is unavailable");
                continue;
              }
              if (!rechecking && isColdWorkspaceCatalog(rawProvider, input.workspaceRoot)) {
                const scanned = yield* scanWorkspaceSnapshot(
                  registry,
                  attempt.instanceId,
                  input.workspaceRoot,
                  input.workspaceScanCwd,
                );
                if (scanned !== undefined) {
                  rawProviders = scanned;
                  const scannedRawProvider = rawProviders.find(
                    (p) => p.instanceId === attempt.instanceId,
                  );
                  if (scannedRawProvider === undefined) {
                    skip(attempt, "provider is not configured");
                    continue;
                  }
                  if (scannedRawProvider !== rawProvider) {
                    rawProvider = scannedRawProvider;
                    provider = projectProvider(rawProvider) ?? provider;
                    if (!provider.enabled) {
                      skip(attempt, "provider is disabled");
                      continue;
                    }
                    if (!isProviderLaunchEligible(provider)) {
                      skip(attempt, "provider is unavailable");
                      continue;
                    }
                    const scannedBlock = usageBlock(
                      provider,
                      failures,
                      now,
                      attempt.model,
                      exactSlugOnly,
                    );
                    if (scannedBlock !== undefined) {
                      const mayUseCredits =
                        findProviderModel(provider, attempt.model, { exactSlugOnly }) !== undefined;
                      const credits: CodexCreditAdmission = mayUseCredits
                        ? (creditAdmissions.get(rawProvider) ??
                          (yield* codexCreditAdmission(
                            provider,
                            now,
                            settings.getSettings,
                            failures,
                          )))
                        : { admitted: false };
                      if (mayUseCredits) creditAdmissions.set(rawProvider, credits);
                      if (!credits.admitted) {
                        skip(
                          attempt,
                          credits.reason
                            ? `${scannedBlock}; credits cannot cover it: ${credits.reason}`
                            : scannedBlock,
                        );
                        continue;
                      }
                      if (
                        pass !== "credits" &&
                        (paceDeferredAttempts.size > 0 || localBusyDeferredAttempts.size > 0)
                      ) {
                        creditDeferredAttempts.add(attemptKey);
                        continue;
                      }
                    }
                    if (
                      pass === "onPace" &&
                      scannedBlock === undefined &&
                      isAheadOfPace(provider, now, attempt.model, exactSlugOnly)
                    ) {
                      paceDeferredAttempts.add(attemptKey);
                      continue;
                    }
                  }
                }
              }
              const model = findProviderModel(provider, attempt.model, { exactSlugOnly });
              if (!model && !rechecking && (preferences.length > 0 || provider.models.length > 0)) {
                skip(attempt, "model is not advertised by the provider");
                continue;
              }
              const selection = colorModelSelection(
                { ...attempt, model: model?.slug ?? attempt.model },
                provider.driver,
              );
              // Duplicate option IDs are intrinsically malformed and stay fatal even on backups.
              const duplicateColorOptions = invalidOptionSelections(
                attempt.options ?? [],
                undefined,
              );
              const duplicateSelectionOptions =
                duplicateColorOptions.length > 0
                  ? duplicateColorOptions
                  : invalidOptionSelections(selection.options ?? [], undefined);
              if (duplicateSelectionOptions.length > 0) {
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: `Model ${selection.model} on provider ${selection.instanceId} rejected options: ${duplicateSelectionOptions.join(" ")}`,
                });
              }
              const validated = yield* (
                input.validate
                  ? input.validate(
                      selection,
                      preferences.length > 0
                        ? "color"
                        : candidate === projectFallback
                          ? "projectFallback"
                          : isFallback
                            ? "failover"
                            : "inherited",
                    )
                  : Effect.succeed(selection)
              ).pipe(
                Effect.catchIf(
                  (error) =>
                    error.code === "provider_unavailable" ||
                    error.code === "model_unavailable" ||
                    (isFallback && error.code === "invalid_request"),
                  (error) => Effect.succeed(error.message),
                ),
              );
              if (typeof validated === "string") {
                skip(attempt, validated.replace(/\.$/, ""));
                continue;
              }
              let rawRefreshedProvider: ServerProvider | undefined;
              let refreshedProvider: ServerProvider | undefined;
              if (input.validate !== undefined) {
                rawProviders = yield* registry.getProviders;
                rawRefreshedProvider = rawProviders.find(
                  (p) => p.instanceId === validated.instanceId,
                );
                if (rawRefreshedProvider === undefined) {
                  skip(attempt, "provider is not configured");
                  continue;
                }
                refreshedProvider = withWorkspaceCatalog(rawRefreshedProvider, input.workspaceRoot);
              }
              const advertisedModel =
                refreshedProvider !== undefined
                  ? findProviderModel(
                      refreshedProvider,
                      exactSlugOnly ? attempt.model : validated.model,
                      { exactSlugOnly },
                    )
                  : model;
              if (
                exactSlugOnly &&
                (validated.model !== attempt.model ||
                  (refreshedProvider !== undefined && advertisedModel === undefined))
              ) {
                skip(attempt, "model is not advertised by the provider");
                continue;
              }
              if (
                rawRefreshedProvider !== undefined &&
                refreshedProvider !== undefined &&
                rawRefreshedProvider !== rawProvider
              ) {
                if (!isProviderLaunchEligible(refreshedProvider)) {
                  skip(attempt, "provider is unavailable");
                  continue;
                }
                const refreshedBlock = usageBlock(
                  refreshedProvider,
                  failures,
                  now,
                  validated.model,
                  exactSlugOnly,
                );
                if (refreshedBlock !== undefined) {
                  const mayUseCredits = advertisedModel !== undefined;
                  const credits: CodexCreditAdmission = mayUseCredits
                    ? (creditAdmissions.get(rawRefreshedProvider) ??
                      (yield* codexCreditAdmission(
                        refreshedProvider,
                        now,
                        settings.getSettings,
                        failures,
                      )))
                    : { admitted: false };
                  if (mayUseCredits) creditAdmissions.set(rawRefreshedProvider, credits);
                  if (!credits.admitted) {
                    skip(
                      attempt,
                      credits.reason
                        ? `${refreshedBlock}; credits cannot cover it: ${credits.reason}`
                        : refreshedBlock,
                    );
                    continue;
                  }
                  if (
                    pass !== "credits" &&
                    (paceDeferredAttempts.size > 0 || localBusyDeferredAttempts.size > 0)
                  ) {
                    creditDeferredAttempts.add(attemptKey);
                    continue;
                  }
                }
                if (
                  pass === "onPace" &&
                  refreshedBlock === undefined &&
                  isAheadOfPace(refreshedProvider, now, validated.model, exactSlugOnly)
                ) {
                  paceDeferredAttempts.add(attemptKey);
                  continue;
                }
              }
              // New Color options must be advertised; legacy effort still works with older catalogs.
              const descriptors = advertisedModel?.capabilities?.optionDescriptors;
              const invalidColorOptions = invalidOptionSelections(
                attempt.options ?? [],
                preferences.length > 0 ? (descriptors ?? []) : descriptors,
              );
              const invalid =
                invalidColorOptions.length > 0
                  ? invalidColorOptions
                  : invalidOptionSelections(validated.options ?? [], descriptors);
              if (invalid.length > 0) {
                const message = `Model ${validated.model} on provider ${validated.instanceId} rejected options: ${invalid.join(" ")}`;
                if (
                  isFallback &&
                  invalidOptionSelections(attempt.options ?? [], undefined).length === 0
                ) {
                  skip(attempt, message);
                  continue;
                }
                return yield* new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message,
                });
              }
              const key = prismSelectionKey(validated);
              if (startedKeys.has(key)) {
                skip(attempt, "selection is already included in this Run group");
                continue;
              }
              const effectiveDriver = refreshedProvider?.driver ?? provider.driver;
              const localPrefix = openCodeUpstreamPrefix(effectiveDriver, validated.model);
              const localConfig =
                localPrefix !== undefined ? saved.prismLocalCapacity[localPrefix] : undefined;
              if (localPrefix !== undefined && localConfig !== undefined) {
                const decision = yield* checkLocalCapacity({
                  instanceId: validated.instanceId,
                  prefix: localPrefix,
                  config: localConfig,
                  pass,
                  reserve: input.reserve === true,
                  probeCache: localProbeCache,
                }).pipe(
                  Effect.provideService(SqlClient.SqlClient, sql),
                  Effect.mapError(
                    () =>
                      // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                      new OrchestratorMcpFailure({
                        code: "orchestration_error",
                        message: "Unable to read local inference capacity.",
                      }),
                  ),
                );
                if (decision.kind === "unreachable") {
                  skip(attempt, `local inference server for "${localPrefix}" is unreachable`);
                  continue;
                }
                if (decision.kind === "busy") {
                  localBusyDeferredAttempts.add(attemptKey);
                  continue;
                }
                if (input.reserve === true) {
                  acquiredLeases.push(decision.release);
                }
              }
              startedKeys.add(key);
              satisfiedCandidates.add(candidateIndex);
              started.push(validated);
              break;
            }
          }
        }
        const [first, ...rest] = started;
        if (first !== undefined) {
          return {
            modelSelection: first,
            modelSelections: [first, ...rest] as readonly [
              ModelSelection,
              ...Array<ModelSelection>,
            ],
            release: releaseLeases,
          };
        }
        // Without a kit the inherited selection was the only candidate; name why it cannot run.
        if (preferences.length === 0 && input.inherited && input.validate)
          yield* input.validate(input.inherited, "inherited");
        return yield* new OrchestratorMcpFailure({
          code: "provider_unavailable",
          message:
            skipped.length === 0
              ? "No eligible model with usage headroom for this Prism role and lane."
              : `No eligible model with usage headroom for this Prism role and lane. Skipped: ${skipped.join("; ")}.`,
        });
      }).pipe(Effect.onError(() => releaseLeases));
    },
  );
  return PrismService.of({ resolve, run });
});
export const layer = Layer.effect(PrismService, make);
