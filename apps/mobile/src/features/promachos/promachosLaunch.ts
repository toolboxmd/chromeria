import {
  isInPromachosHome,
  promachosHomeRefs,
  promachosHomes,
  promachosMembership,
} from "@t3tools/client-runtime/promachos/conversations";
import { enabledEnvironmentIds } from "@t3tools/client-runtime/state/connections";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import { environmentCatalog } from "../../connection/catalog";
import { mobilePreferencesAtom } from "../../state/preferences";
import { resolveMobileProjectGroupingSettings } from "../../state/project-grouping.logic";
import { environmentProjects } from "../../state/projects";
import { environmentServerConfigsAtom, serverEnvironment } from "../../state/server";
import { environmentShell } from "../../state/shell";
import { environmentThreadShells } from "../../state/threads";
import {
  navigationCustomizationAvailable,
  resolveHiddenNavigationTabs,
} from "../layout/workspace/navigation-tab-order";

const membershipAtom = Atom.family((key: string) => {
  const [environmentId, threadId] = JSON.parse(key) as [EnvironmentId, ThreadId];
  return Atom.make((get) => {
    const catalog = get(environmentCatalog.catalogValueAtom);
    if (!catalog.isReady) return "unknown" as const;
    const configs = get(environmentServerConfigsAtom);
    const environments = [...enabledEnvironmentIds(catalog)].map((id) => ({
      settingsLive: configs.has(id) && get(serverEnvironment.configLiveAtom(id)),
      projectsLive: get(environmentShell.statusAtom(id)) === "live",
    }));
    const preferences = get(mobilePreferencesAtom);
    // Grouping decides which projects join a home, so it must be the phone's own.
    if (!AsyncResult.isSuccess(preferences)) return "unknown" as const;
    const shell = get(environmentThreadShells.threadShellAtom({ environmentId, threadId }));
    return promachosMembership({
      projectRef: shell === null ? null : { environmentId, projectId: shell.projectId },
      environments,
      configs,
      projects: get(environmentProjects.projectsAtom),
      grouping: resolveMobileProjectGroupingSettings(preferences.value),
    });
  }).pipe(Atom.withLabel(`promachos-conversation-membership:${key}`));
});

/**
 * Whether the remembered Promachos conversation is still in the home, "unknown" until every
 * connected machine has answered live this session. Another device may have moved the home since
 * it was remembered, and the launch cache may predate that.
 */
export function promachosConversationMembershipAtom(conversation: {
  readonly environmentId: string;
  readonly threadId: string;
}) {
  return membershipAtom(JSON.stringify([conversation.environmentId, conversation.threadId]));
}

const kindAtom = Atom.family((key: string) => {
  const [environmentId, threadId] = JSON.parse(key) as [EnvironmentId, ThreadId];
  return Atom.make((get) => {
    const preferences = get(mobilePreferencesAtom);
    if (!AsyncResult.isSuccess(preferences)) return "unknown" as const;
    const hidden =
      navigationCustomizationAvailable() &&
      resolveHiddenNavigationTabs(preferences.value.hiddenNavigationTabs).includes("promachos");
    if (hidden) return "chat" as const;
    const shell = get(environmentThreadShells.threadShellAtom({ environmentId, threadId }));
    const configs = get(environmentServerConfigsAtom);
    if (shell === null || !configs.has(environmentId)) return "unknown" as const;
    const projects = get(environmentProjects.projectsAtom);
    const refs = promachosHomeRefs(
      projects,
      promachosHomes(configs, projects, null),
      resolveMobileProjectGroupingSettings(preferences.value),
    );
    return isInPromachosHome({ environmentId, projectId: shell.projectId }, refs)
      ? ("promachos" as const)
      : ("chat" as const);
  }).pipe(Atom.withLabel(`promachos-thread-kind:${key}`));
});

/**
 * Whether a thread is a Promachos conversation or an ordinary chat, as its screen renders it: by
 * the homes known now, cached ones included, so an offline machine does not hold the answer. It
 * is "unknown" until this thread's row and its own machine's settings are known. With the
 * Promachos tab hidden the mode is off and every thread is a chat.
 */
export function promachosThreadKindAtom(thread: {
  readonly environmentId: string;
  readonly threadId: string;
}) {
  return kindAtom(JSON.stringify([thread.environmentId, thread.threadId]));
}
