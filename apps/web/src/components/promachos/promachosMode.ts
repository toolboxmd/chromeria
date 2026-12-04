/**
 * Promachos mode: a chat-first view of the Promachos home's conversations, switched per client. Each
 * environment names its own home in its server settings (Settings → Promachos); the home spans every
 * project the sidebar merges with one, so the Promachos runs on any machine.
 */
import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ProjectId, ScopedProjectRef } from "@t3tools/contracts";
import { useRouter } from "@tanstack/react-router";
import * as Schema from "effect/Schema";

import { promachosMultipleModelSelections } from "@t3tools/client-runtime/promachos/start";

import { useLocalStorage } from "../../hooks/useLocalStorage";
import { useNewThreadHandler } from "../../hooks/useHandleNewThread";
import { useClientSettings } from "../../hooks/useSettings";
import { selectProjectGroupingSettings } from "@t3tools/client-runtime/state/project-grouping";
import { usePrimaryEnvironmentId } from "../../state/environments";
import { readThreadShell, useProjects, useServerConfigs } from "../../state/entities";
import { useComposerDraftStore } from "../../composerDraftStore";
import { resolveThreadRouteTarget } from "../../threadRoutes";
import {
  NO_PROMACHOS_VIEW_PLACES,
  PromachosViewPlaces,
  switchPromachosView,
  type PromachosView,
} from "./promachosViewSwitch";
import {
  isInPromachosHome,
  promachosHomeRefs,
  promachosHomes,
} from "@t3tools/client-runtime/promachos/conversations";

const PROMACHOS_MODE_STORAGE_KEY = "chromeria:promachos-mode";

export function usePromachosMode(): [boolean, (enabled: boolean) => void] {
  const [enabled, setEnabled] = useLocalStorage(PROMACHOS_MODE_STORAGE_KEY, false, Schema.Boolean);
  return [enabled, setEnabled];
}

const PROMACHOS_VIEW_PLACES_STORAGE_KEY = "chromeria:promachos-view-places";

/**
 * Whether Promachos mode is on, and a switch between the two views that returns each to the page
 * it was left on. The Code sidebar stays mounted behind Promachos mode, so the order matters: it
 * is hidden before the route leaves its thread, and shown only once the route is back.
 */
export function useSwitchPromachosView(): [boolean, (to: PromachosView) => void] {
  const [enabled, setEnabled] = usePromachosMode();
  const [places, setPlaces] = useLocalStorage(
    PROMACHOS_VIEW_PLACES_STORAGE_KEY,
    NO_PROMACHOS_VIEW_PLACES,
    PromachosViewPlaces,
  );
  const { refs } = usePromachosHome();
  const router = useRouter();
  const switchView = (to: PromachosView) => {
    if ((to === "promachos") === enabled) return;
    const target = resolveThreadRouteTarget(router.state.matches.at(-1)?.params ?? {});
    const open =
      target === null
        ? null
        : target.kind === "server"
          ? readThreadShell(target.threadRef)
          : useComposerDraftStore.getState().getDraftSession(target.draftId);
    const path = router.state.location.href;
    const next = switchPromachosView({
      to,
      places,
      path,
      openThreadView: !open
        ? null
        : isInPromachosHome(scopeProjectRef(open.environmentId, open.projectId), refs)
          ? "promachos"
          : "code",
    });
    setPlaces(next.places);
    if (to === "promachos") {
      setEnabled(true);
      if (next.path !== path) void router.navigate({ href: next.path });
    } else if (next.path === path) {
      setEnabled(false);
    } else {
      void router.navigate({ href: next.path }).then(() => setEnabled(false));
    }
  };
  return [enabled, switchView];
}

/**
 * The Promachos home as the connected environments name it: `start` is where a new conversation
 * opens, null when no environment names a home this client knows, and `refs` every project of it.
 * `active: false` skips the work for callers outside Promachos mode.
 */
export function usePromachosHome(active = true): {
  readonly start: ScopedProjectRef | null;
  readonly refs: ReadonlyArray<ScopedProjectRef>;
} {
  const projects = useProjects();
  const configs = useServerConfigs();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const groupingSettings = useClientSettings(selectProjectGroupingSettings);
  const homes = active ? promachosHomes(configs, projects, primaryEnvironmentId) : [];
  return {
    start: homes[0] ?? null,
    refs: promachosHomeRefs(projects, homes, groupingSettings),
  };
}

/**
 * The project the landing page starts a draft in: the home while Promachos mode is on, so a
 * discarded draft or a remembered conversation that is gone leaves the user in his chats.
 */
export function usePromachosLanding<T extends { environmentId: EnvironmentId; id: ProjectId }>(
  mostRecent: T | null,
): { environmentId: EnvironmentId; id: ProjectId } | null {
  const [enabled] = usePromachosMode();
  const { start } = usePromachosHome(enabled);
  return start === null ? mostRecent : { environmentId: start.environmentId, id: start.projectId };
}

/** Whether a thread in `projectRef` renders as a Promachos chat right now. */
function usePromachosChat(projectRef: ScopedProjectRef | null): boolean {
  const [enabled] = usePromachosMode();
  const { refs } = usePromachosHome(enabled);
  return enabled && projectRef !== null && isInPromachosHome(projectRef, refs);
}

/**
 * Opens a new Promachos conversation in the home. Its first send starts on
 * the Promachos's Prism role when that role has a model list
 * (`withPromachosStart`, toolboxmd/chromeria#115).
 */
export function useStartPromachosConversation() {
  const startNewThread = useNewThreadHandler();
  return (home: ScopedProjectRef) => startNewThread(home);
}

/** Keep home/model and saved fanout presentation policy behind one chat-view hook. */
export function usePromachosPresentation<T>(
  projectRef: ScopedProjectRef | null,
  configuredModels: ReadonlyArray<unknown>,
  savedMultipleModels: T | null,
) {
  const enabled = usePromachosChat(projectRef);
  const models = enabled ? configuredModels : null;
  return {
    enabled,
    models,
    multipleModels: promachosMultipleModelSelections(savedMultipleModels, models),
  };
}
