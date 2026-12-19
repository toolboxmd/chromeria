import { createStore } from "zustand/vanilla";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  planPrismRolePatch,
  prismWriteObserved,
  type PrismWriteExpectation,
} from "./PrismSettings.logic";

type Plan = ReturnType<typeof planPrismRolePatch>;
type Environments = Parameters<typeof prismWriteObserved>[1];
interface PrismSaveState {
  pendingWrite:
    | ({
        plan: Plan;
        expectation: PrismWriteExpectation;
      } & ({ acknowledged: false } | { acknowledged: true; atReceipt: Environments }))
    | null;
  saveError: string | null;
  begin: (plan: Plan, expectation: PrismWriteExpectation) => boolean;
  acknowledge: (failed: ReadonlySet<EnvironmentId>, atReceipt: Environments) => void;
  observe: (environments: Environments) => void;
  fail: (message: string) => void;
  setSaveError: (message: string | null) => void;
}

export function createPrismSaveStore() {
  return createStore<PrismSaveState>((set, get) => ({
    pendingWrite: null,
    saveError: null,
    begin: (plan, expectation) => {
      if (get().pendingWrite) return false;
      set({ pendingWrite: { plan, expectation, acknowledged: false }, saveError: null });
      return true;
    },
    acknowledge: (failed, atReceipt) => {
      const pending = get().pendingWrite;
      if (!pending) return;
      const plan = {
        ...pending.plan,
        serverWrites: pending.plan.serverWrites.filter((write) => !failed.has(write.environmentId)),
      };
      set({
        pendingWrite: prismWriteObserved(plan, atReceipt, pending.expectation)
          ? null
          : { ...pending, plan, acknowledged: true, atReceipt },
      });
    },
    observe: (environments) => {
      const pending = get().pendingWrite;
      if (
        pending?.acknowledged &&
        prismWriteObserved(pending.plan, environments, pending.expectation, pending.atReceipt)
      ) {
        set({ pendingWrite: null });
      }
    },
    fail: (saveError) => set({ pendingWrite: null, saveError }),
    setSaveError: (saveError) => set({ saveError }),
  }));
}

// Scope navigation remounts the settings page. The write and its snapshot barrier must outlive it.
export const prismSaveStore = createPrismSaveStore();
