import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";
import type { ServerSettings } from "@t3tools/contracts/settings";

import {
  isThreadVisibleInNavigation,
  type EnvironmentProject,
  type EnvironmentThreadShell,
} from "../state/models.ts";
import { threadKey } from "../state/entities.ts";
import type { OlderSettledScope } from "../state/olderSettledThreads.ts";
import {
  deriveLogicalProjectKeyFromSettings,
  type ProjectGroupingSettings,
} from "../state/projectGrouping.ts";
import { effectiveSnoozed, type ThreadSnoozeShell } from "../state/threadSettled.ts";
import { movedThreadCopyKeys } from "../state/threadShell.ts";
import { sortSettledThreads, type SettledThreadTimestampInput } from "../state/threadSort.ts";

type HomeProject = Pick<
  EnvironmentProject,
  "environmentId" | "id" | "workspaceRoot" | "repositoryIdentity"
>;

/**
 * The homes the connected environments name in their own settings, limited to projects this client
 * knows. `preferredEnvironmentId`'s home comes first, so a new conversation starts there.
 */
export function promachosHomes(
  configs: ReadonlyMap<EnvironmentId, { readonly settings: Pick<ServerSettings, "promachosHome"> }>,
  projects: ReadonlyArray<Pick<EnvironmentProject, "environmentId" | "id">>,
  preferredEnvironmentId: EnvironmentId | null,
): ScopedProjectRef[] {
  const homes: ScopedProjectRef[] = [];
  for (const [environmentId, config] of configs) {
    const projectId = config.settings.promachosHome;
    if (projectId === null) continue;
    if (
      !projects.some(
        (project) => project.environmentId === environmentId && project.id === projectId,
      )
    )
      continue;
    const home = { environmentId, projectId };
    if (environmentId === preferredEnvironmentId) homes.unshift(home);
    else homes.push(home);
  }
  return homes;
}

/**
 * The projects that make up the Promachos home: each named home and every project the sidebar
 * merges with one, such as the same repository on a machine that names no home. The Promachos runs
 * on any of them.
 */
export function promachosHomeRefs(
  projects: ReadonlyArray<HomeProject>,
  homes: ReadonlyArray<ScopedProjectRef>,
  settings: ProjectGroupingSettings,
): ScopedProjectRef[] {
  if (homes.length === 0) return [];
  const homeKeys = new Set(
    projects
      .filter((project) =>
        isInPromachosHome({ environmentId: project.environmentId, projectId: project.id }, homes),
      )
      .map((project) => deriveLogicalProjectKeyFromSettings(project, settings)),
  );
  return projects
    .filter((project) => homeKeys.has(deriveLogicalProjectKeyFromSettings(project, settings)))
    .map((project) => ({ environmentId: project.environmentId, projectId: project.id }));
}

/**
 * Whether a thread's project is in the Promachos home. "unknown" until the client knows the thread
 * and every named home's project, and every connected environment has answered this session with
 * its settings and projects: a cached copy may predate a home another device chose, and a "no"
 * from it would wrongly drop the thread.
 */
export function promachosMembership(input: {
  readonly projectRef: ScopedProjectRef | null;
  readonly environments: ReadonlyArray<{
    readonly settingsLive: boolean;
    readonly projectsLive: boolean;
  }>;
  readonly configs: ReadonlyMap<
    EnvironmentId,
    { readonly settings: Pick<ServerSettings, "promachosHome"> }
  >;
  readonly projects: ReadonlyArray<HomeProject>;
  readonly grouping: ProjectGroupingSettings;
}): "in" | "out" | "unknown" {
  const live = input.environments.every(
    (environment) => environment.settingsLive && environment.projectsLive,
  );
  if (!live || input.projectRef === null) return "unknown";
  const homes = promachosHomes(input.configs, input.projects, null);
  // A home whose project has not reached this client yet may take the thread in.
  const named = [...input.configs.values()].filter(
    (config) => config.settings.promachosHome !== null,
  );
  if (homes.length < named.length) return "unknown";
  const refs = promachosHomeRefs(input.projects, homes, input.grouping);
  return isInPromachosHome(input.projectRef, refs) ? "in" : "out";
}

export function isInPromachosHome(
  projectRef: ScopedProjectRef,
  homeRefs: ReadonlyArray<ScopedProjectRef>,
): boolean {
  return homeRefs.some(
    (ref) =>
      ref.environmentId === projectRef.environmentId && ref.projectId === projectRef.projectId,
  );
}

/**
 * The Promachos's conversations: the home's own top-level threads on every
 * machine, newest activity first. Drafters he starts as child threads stay in
 * the Lineage section of the conversation that started them. A moved conversation
 * shows only where it continues, when this list holds that copy.
 */
export function promachosConversations<
  T extends Pick<
    EnvironmentThreadShell,
    | "id"
    | "environmentId"
    | "projectId"
    | "archivedAt"
    | "latestUserMessageAt"
    | "updatedAt"
    | "lineage"
    | "delegatedFrom"
    | "handoff"
    | "movedFrom"
  >,
>(threads: ReadonlyArray<T>, homeRefs: ReadonlyArray<ScopedProjectRef>): T[] {
  if (homeRefs.length === 0 || threads.length === 0) return [];
  const homeSet =
    homeRefs.length > 2
      ? new Set(homeRefs.map((ref) => `${ref.environmentId}\0${ref.projectId}`))
      : null;
  const keyed: Array<{ readonly thread: T; readonly activityMs: number }> = [];
  for (const thread of threads) {
    const inHome =
      homeSet !== null
        ? homeSet.has(`${thread.environmentId}\0${thread.projectId}`)
        : isInPromachosHome(thread, homeRefs);
    if (inHome && isThreadVisibleInNavigation(thread)) {
      keyed.push({ thread, activityMs: lastActivityMs(thread) });
    }
  }
  keyed.sort((left, right) => right.activityMs - left.activityMs);
  const listed = keyed.map((entry) => entry.thread);
  // Only a continuation this list shows hides its source; otherwise both would vanish.
  const movedCopies = movedThreadCopyKeys(listed);
  if (movedCopies.size === 0) return listed;
  return listed.filter(
    (thread) =>
      !movedCopies.has(threadKey({ environmentId: thread.environmentId, threadId: thread.id })),
  );
}

/**
 * Promachos mode's list: a conversation the user snoozed or settled leaves it for its own group,
 * as in the thread list, and returns when it wakes or is un-settled. `supports` is false for an
 * environment whose server has not answered yet; its conversations stay listed.
 */
export function promachosConversationGroups<
  T extends ThreadSnoozeShell &
    SettledThreadTimestampInput &
    Pick<EnvironmentThreadShell, "id" | "environmentId" | "settledOverride">,
>(
  conversations: ReadonlyArray<T>,
  options: {
    readonly now: string;
    readonly supports: (environmentId: EnvironmentId) => boolean;
  },
): { readonly active: T[]; readonly snoozed: T[]; readonly settled: T[] } {
  const groups = { active: [] as T[], snoozed: [] as T[], settled: [] as T[] };
  for (const conversation of conversations) {
    const supported = options.supports(conversation.environmentId);
    (supported && effectiveSnoozed(conversation, options)
      ? groups.snoozed
      : supported && conversation.settledOverride === "settled"
        ? groups.settled
        : groups.active
    ).push(conversation);
  }
  // Settled rows run newest settle first, the order the server pages older ones in.
  return { ...groups, settled: sortSettledThreads(groups.settled) };
}

/** The home's projects per environment: the scope its older settled conversations page in. */
export function promachosOlderSettledScopes(
  homeRefs: ReadonlyArray<ScopedProjectRef>,
): OlderSettledScope[] {
  const scopes = new Map<EnvironmentId, ScopedProjectRef["projectId"][]>();
  for (const ref of homeRefs) {
    const existing = scopes.get(ref.environmentId);
    if (existing) existing.push(ref.projectId);
    else scopes.set(ref.environmentId, [ref.projectId]);
  }
  return [...scopes].map(([environmentId, projectIds]) => ({ environmentId, projectIds }));
}

function lastActivityMs(thread: {
  readonly latestUserMessageAt: string | null;
  readonly updatedAt: string;
}): number {
  if (thread.latestUserMessageAt !== null) {
    const parsed = Date.parse(thread.latestUserMessageAt);
    if (!Number.isNaN(parsed)) return parsed;
  }
  const updated = Date.parse(thread.updatedAt);
  return Number.isNaN(updated) ? 0 : updated;
}
