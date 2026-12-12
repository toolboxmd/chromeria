/**
 * Promachos mode: a chat-first view of the Promachos home's conversations, switched per client. Each
 * environment names its own home in its server settings (Settings → Promachos); the home spans every
 * project the sidebar merges with one, so the Promachos runs on any machine.
 */
import { scopeProjectRef } from "@t3tools/client-runtime/environment";
import { enabledEnvironmentIds } from "@t3tools/client-runtime/state/connections";
import type { EnvironmentId, ProjectId, ScopedProjectRef } from "@t3tools/contracts";
import { useAtomValue } from "@effect/atom-react";
import { useRouter } from "@tanstack/react-router";
import { useEffect, useSyncExternalStore } from "react";
import * as Schema from "effect/Schema";
import { Atom } from "effect/reactivity";

import { promachosMultipleModelSelections } from "@t3tools/client-runtime/promachos/start";

import { environmentCatalog } from "../../connection/catalog";
import { useLocalStorage } from "../../hooks/useLocalStorage";
import { useNewThreadHandler } from "../../hooks/useHandleNewThread";
import { useClientSettings, useClientSettingsHydrationStatus } from "../../hooks/useSettings";
import {
  projectGroupsByRepository,
  selectProjectGroupingSettings,
} from "@t3tools/client-runtime/state/project-grouping";
import { usePrimaryEnvironmentId } from "../../state/environments";
import { useProjects, useServerConfigs, useThreadShell } from "../../state/entities";
import { environmentPresentations } from "../../state/presentation";
import { environmentProjects } from "../../state/projects";
import { serverEnvironment } from "../../state/server";
import { environmentShell } from "../../state/shell";
import { useThreadRouteTarget } from "../../hooks/useThreadRouteTarget";
import { resolveThreadRouteTarget } from "../../threadRoutes";
import { useComposerDraftStore } from "../../composerDraftStore";
import {
  NO_PROMACHOS_VIEW_PLACES,
  promachosOpenPlaceView,
  promachosViewPath,
  recordPromachosPlace,
  threadRouteTargetHref,
  threadRouteTargetKey,
  type PromachosView,
} from "./promachosViewSwitch";
import {
  isInPromachosHome,
  promachosHomeRefs,
  promachosHomes,
} from "@t3tools/client-runtime/promachos/conversations";

const PROMACHOS_MODE_STORAGE_KEY = "chromeria:promachos-mode";

const NO_MEMBERSHIP_FACTS = { ready: false as const };

/** Per-environment live-versus-cache facts. Not ready until the catalog is. */
const promachosMembershipFactsAtom = Atom.make((get) => {
  const catalog = get(environmentCatalog.catalogValueAtom);
  if (!catalog.isReady) return NO_MEMBERSHIP_FACTS;
  const configs = get(environmentPresentations.serverConfigsAtom);
  const live = new Map<EnvironmentId, { settingsLive: boolean; projectsLive: boolean }>();
  const confirmedRoots = new Map<EnvironmentId, ReadonlySet<string>>();
  for (const environmentId of enabledEnvironmentIds(catalog)) {
    const shell = get(environmentShell.stateValueAtom(environmentId));
    live.set(environmentId, {
      settingsLive:
        configs.has(environmentId) && get(serverEnvironment.configLiveAtom(environmentId)),
      projectsLive: shell.status === "live",
    });
    confirmedRoots.set(environmentId, shell.confirmedRepositoryIdentityRoots ?? new Set());
  }
  return {
    ready: true as const,
    live,
    confirmedRoots,
    configs,
    projects: get(environmentProjects.projectsAtom),
  };
}).pipe(Atom.withLabel("promachos-membership-facts"));

export function usePromachosMode(): [boolean, (enabled: boolean) => void] {
  const [enabled, setEnabled] = useLocalStorage(PROMACHOS_MODE_STORAGE_KEY, false, Schema.Boolean);
  return [enabled, setEnabled];
}

// The thread last open in each view and the one open now, kept per window and only while it
// lives: a stored value would be shared by every window, and each would write its own thread.
let viewPlaces = NO_PROMACHOS_VIEW_PLACES;
let openThread: { readonly view: PromachosView; readonly path: string } | null = null;

// A switch to Code that is still navigating, with the thread it started on. Until the route leaves
// that thread the Code sidebar keeps the thread it last showed. A navigation that never happens
// (declined, failed) leaves it pending until the user opens something else.
interface PendingCodeSwitch {
  readonly fromKey: string | null;
  /** Where the switch is going; only a thread that arrives there counts as put back by it. */
  readonly toHref: string;
  /** Whether the Code sidebar already showed that thread, so the list need not scroll to it. */
  readonly restoresInPlace: boolean;
}
let pendingCodeSwitch: PendingCodeSwitch | null = null;
const pendingCodeSwitchListeners = new Set<() => void>();
function setPendingCodeSwitch(pending: PendingCodeSwitch | null) {
  pendingCodeSwitch = pending;
  for (const listener of pendingCodeSwitchListeners) listener();
}
function subscribePendingCodeSwitch(listener: () => void) {
  pendingCodeSwitchListeners.add(listener);
  return () => pendingCodeSwitchListeners.delete(listener);
}

export function usePendingCodeSwitch(): PendingCodeSwitch | null {
  return useSyncExternalStore(subscribePendingCodeSwitch, () => pendingCodeSwitch);
}

/** Ends `pending` once the route has moved; a newer switch is left alone. */
export function settleCodeSwitch(pending: PendingCodeSwitch): void {
  if (pendingCodeSwitch === pending) setPendingCodeSwitch(null);
}

/**
 * Records the open thread or draft as the place of the view it belongs to. Mounted once by the
 * app shell, outside the two sidebars: a hidden sidebar runs no effects.
 */
export function useRecordPromachosViewPlace(): void {
  const target = useThreadRouteTarget();
  const thread = useThreadShell(target?.kind === "server" ? target.threadRef : null);
  const draft = useComposerDraftStore((store) =>
    target?.kind === "draft" ? store.getDraftSession(target.draftId) : null,
  );
  const router = useRouter();
  const open = thread ?? draft;
  // Same rule as promachosMembership: unknown until every enabled environment has answered
  // live. A cached "no" on another machine can hide a home, and leaving would not correct a
  // Code place recorded from it. Grouping comes from client settings, so wait until those settle.
  const facts = useAtomValue(promachosMembershipFactsAtom);
  const grouping = useClientSettings(selectProjectGroupingSettings);
  const hydration = useClientSettingsHydrationStatus();
  const settingsReady = hydration === "ready" || hydration === "failed";
  const [promachosMode] = usePromachosMode();
  const projectRef = open == null ? null : scopeProjectRef(open.environmentId, open.projectId);
  const view: PromachosView | null =
    projectRef === null || !settingsReady || !facts.ready
      ? null
      : promachosOpenPlaceView({
          projectRef,
          environments: [...facts.live.values()],
          configs: facts.configs,
          projects: facts.projects,
          grouping,
          // A live shell can still be waiting on git identity. Until it arrives, repository
          // grouping can pull this project into a home, so it is not Code yet.
          unconfirmedRepositoryIdentity: facts.projects.some(
            (project) =>
              projectGroupsByRepository(project, grouping) &&
              facts.confirmedRoots.get(project.environmentId)?.has(project.workspaceRoot) !== true,
          ),
        });
  const path = target === null ? null : threadRouteTargetHref(router, target);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- records the open thread in module state; links, history and the palette open threads, so no single handler can
  useEffect(() => {
    openThread = view === null || path === null ? null : { view, path };
    if (openThread !== null)
      viewPlaces = recordPromachosPlace(viewPlaces, openThread, promachosMode);
  }, [view, path, promachosMode]);
}

/**
 * Promachos mode and the switch that returns each view to the thread last open in it. The mode
 * changes first, so the page opened already belongs to the new view. The mounted Code sidebar must
 * never follow the route to a Promachos thread: see `followCodeSidebarRoute`.
 */
export function useSwitchPromachosView(): [boolean, (to: PromachosView) => void] {
  const [enabled, setEnabled] = usePromachosMode();
  const router = useRouter();
  const switchView = (to: PromachosView) => {
    if ((to === "promachos") === enabled) return;
    const path = router.state.location.href;
    const next = promachosViewPath({
      to,
      places: viewPlaces,
      path,
      openThreadView: openThread?.view ?? null,
    });
    if (to === "promachos") {
      setPendingCodeSwitch(null);
      setEnabled(true);
      if (next !== path) void router.navigate({ href: next });
      return;
    }
    if (next !== path) {
      const target = resolveThreadRouteTarget(router.state.matches.at(-1)?.params ?? {});
      setPendingCodeSwitch({
        fromKey: threadRouteTargetKey(target),
        toHref: next,
        restoresInPlace: viewPlaces.codeShownInCode,
      });
    }
    setEnabled(false);
    if (next !== path) void router.navigate({ href: next });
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
 * The project the landing page starts a draft in, from the projects most recent first. In
 * Promachos mode it is the home, so a discarded draft or a remembered conversation that is gone
 * leaves the user in his chats. In Code it is the first project outside the home, whose drafts
 * the Code list shows.
 */
export function usePromachosLanding<T extends { environmentId: EnvironmentId; id: ProjectId }>(
  projects: ReadonlyArray<T>,
): { environmentId: EnvironmentId; id: ProjectId } | null {
  const [enabled] = usePromachosMode();
  const { start, refs } = usePromachosHome();
  if (enabled && start !== null) return { environmentId: start.environmentId, id: start.projectId };
  return (
    projects.find(
      (project) =>
        !isInPromachosHome({ environmentId: project.environmentId, projectId: project.id }, refs),
    ) ??
    projects[0] ??
    null
  );
}

/** The home's projects as `environmentId:projectId` keys, as the sidebar keys its drafts. */
export function usePromachosHomeKeys(): ReadonlySet<string> {
  return new Set(usePromachosHome().refs.map((ref) => `${ref.environmentId}:${ref.projectId}`));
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
