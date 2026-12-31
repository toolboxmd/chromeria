import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { msg, useMessages } from "gt-react";
import { useEffect } from "react";
import { useStore } from "zustand";
import { readEnvironment, useEnvironments } from "../../state/environments";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { prismSaveStore } from "./PrismSettings.state";
import {
  planPrismInstanceFallbacksPatch,
  planPrismRolePatch,
  type PrismRoleUpdate,
  type PrismWriteExpectation,
} from "./PrismSettings.logic";
import { persistScopedSettingsPatch } from "./scopedSettings";
import { useSettingsScope } from "./SettingsScopeContext";

/** Both pages share one write barrier so a scope change cannot overwrite an in-flight kit edit. */
export function usePrismSettingsSave(): {
  pendingWrite: ReturnType<typeof prismSaveStore.getState>["pendingWrite"];
  saveError: string | null;
  setSaveError: (message: string | null) => void;
  savePlan: (
    plan: ReturnType<typeof planPrismRolePatch>,
    expectation: PrismWriteExpectation,
  ) => Promise<void>;
  saveRole: (update: PrismRoleUpdate) => Promise<void>;
  saveInstanceFallbacks: (
    instanceId: ProviderInstanceId,
    fallbacks: readonly ProviderInstanceId[],
  ) => Promise<void>;
} {
  const m = useMessages();
  const { scope, environments } = useSettingsScope();
  const { pendingWrite, saveError, setSaveError } = useStore(prismSaveStore);
  const { environments: allEnvironments } = useEnvironments();
  const persist = useAtomCommand(serverEnvironment.updateSettings, { reportFailure: false });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Settle the pending settings write when server environment observations acknowledge it.
  useEffect(() => {
    if (pendingWrite?.acknowledged) prismSaveStore.getState().observe(allEnvironments);
  }, [allEnvironments, pendingWrite]);
  async function savePlan(
    plan: ReturnType<typeof planPrismRolePatch>,
    expectation: PrismWriteExpectation,
  ) {
    if (plan.unavailableReason) throw new Error(plan.unavailableReason);
    if (!prismSaveStore.getState().begin(plan, expectation)) {
      throw new Error(m(msg("Wait for the current settings update to finish.")));
    }
    // Read each target at its own RPC receipt, even if navigation unmounted this hook.
    const atReceipt: NonNullable<ReturnType<typeof readEnvironment>>[] = [];
    let result;
    try {
      result = await persistScopedSettingsPatch(
        plan,
        async (request) => {
          const response = await persist(request);
          const environment = readEnvironment(request.environmentId);
          if (environment) atReceipt.push(environment);
          return response;
        },
        () => {},
      );
    } catch (cause) {
      prismSaveStore
        .getState()
        .fail(cause instanceof Error ? cause.message : m(msg("Could not save preferences.")));
      throw cause;
    }
    const failed = new Set(result.failedEnvironments.map((env) => env.environmentId));
    prismSaveStore.getState().acknowledge(failed, atReceipt);
    if (failed.size) {
      const labels = result.failedEnvironments.map((env) => env.label).join(", ");
      const message = result.savedEnvironmentCount
        ? m(
            msg`Could not save preferences on ${{ labels }}. Other selected environments saved the change.`,
          )
        : m(msg`Could not save preferences on ${{ labels }}.`);
      // The list editor restores its order silently, so the page shows why.
      setSaveError(message);
      throw new Error(message);
    }
  }
  const saveRole = (update: PrismRoleUpdate) =>
    savePlan(planPrismRolePatch(scope, environments, update, m), update).catch((cause: unknown) => {
      setSaveError(cause instanceof Error ? cause.message : m(msg("Could not save preferences.")));
      throw cause;
    });
  const saveInstanceFallbacks = (
    instanceId: ProviderInstanceId,
    fallbacks: readonly ProviderInstanceId[],
  ) =>
    savePlan(planPrismInstanceFallbacksPatch(scope, environments, instanceId, fallbacks, m), {
      kind: "instanceFallbacks",
      instanceId,
      fallbacks,
    }).catch((cause: unknown) => {
      setSaveError(cause instanceof Error ? cause.message : m(msg("Could not save preferences.")));
      throw cause;
    });
  return { pendingWrite, saveError, setSaveError, savePlan, saveRole, saveInstanceFallbacks };
}
