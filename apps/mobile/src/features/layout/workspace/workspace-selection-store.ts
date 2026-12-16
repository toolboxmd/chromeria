import type { NavigationState } from "@react-navigation/native";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Linking from "expo-linking";
import { AppState, Dimensions, Platform } from "react-native";

import { environmentCatalog } from "../../../connection/catalog";
import { deriveLayout } from "../../../lib/layout";
import {
  NATIVE_METRICS_TIMEOUT_MS,
  nativeWorkspaceColumnsSupportedFor,
} from "../../../native/NativeWorkspaceColumns";
import {
  currentNativeLayoutMetrics,
  firstNativeLayoutMetrics,
} from "../../../native/native-layout-metrics";
import {
  loadPreferences,
  savePreferencesPatch,
  updatePreferences,
} from "../../../persistence/imperative";
import { rootStackState, type RootStackNavigation } from "../../../lib/root-stack-reset";
import { workspaceRoutesOf } from "../workspace-overlay-routes";
import type { ThreadWorkGroupScrollPosition } from "../../threads/thread-feed-scroll-position";
import type { WorkspaceSelections } from "../../../persistence/mobile-preferences";
import { appAtomRegistry } from "../../../state/atom-registry";
import { environmentPresentations } from "../../../state/presentation";
import { environmentShell } from "../../../state/shell";
import { environmentThreadShells, startOpeningEnvironmentThread } from "../../../state/threads";
import { agentNotificationLaunchRouted } from "../../agent-awareness/notificationNavigation";
import {
  promachosConversationMembershipAtom,
  promachosThreadKindAtom,
} from "../../promachos/promachosLaunch";
import { rootNavigationPending } from "../../../lib/rootNavigation";
import {
  navigationCustomizationAvailable,
  resolveHiddenNavigationTabs,
  type NavigationTab,
} from "./navigation-tab-order";
import { resolveWorkspaceLaunch } from "./workspace-launch";
import type { WorkspaceTab } from "./workspace-tabs-state";
import {
  rememberedSettingsPage,
  rememberedThreadReopens,
  threadHasPageOpened,
  workspaceSelectionsIn,
  type WorkspaceSelectionCheck,
  type WorkspaceThreadKind,
} from "./workspace-tab-navigation";

// Only iOS columns reopen a remembered page; Android always opens a tab on its list.
const REMEMBERS = Platform.OS === "ios";

// Read synchronously when a tab opens, so it lives in memory and is saved when the app leaves
// the foreground rather than on every chat switch.
let selections: WorkspaceSelections = {};
let saved = selections;
let hydration: Promise<void> | null = null;
// The chat a tab switch or a cold start reopened by itself, until the user opens something.
let reopened: WorkspaceSelections["threads"];
let reopenings = 0;
// The newest chat shown before anything said whether it is a Promachos conversation, as while its
// machine has not answered. It becomes Chats' page once known to be a chat.
let undecided:
  | { readonly name: string; readonly key?: string; readonly params?: object }
  | undefined;

function save() {
  const writing = currentWorkspaceSelections();
  if (saved === writing) return;
  // Marked saved only once written, so a failed write is retried on the next background.
  void savePreferencesPatch({ workspaceSelections: writing })
    .then(() => {
      saved = writing;
    })
    .catch(() => undefined);
}

// Route keys only name routes of the session that wrote them; a saved one would make a tab rebuild
// its page under a stale key, which UIKit animates as a pop and a push.
function withoutRouteKeys(saved: WorkspaceSelections | undefined): WorkspaceSelections {
  const omitKey = <Selection extends { readonly key?: string }>({ key: _, ...rest }: Selection) =>
    rest;
  const {
    threads,
    pullRequests,
    issues,
    settingsKey: _,
    threadsDraft: _draft,
    ...rest
  } = saved ?? {};
  return {
    ...rest,
    ...(threads ? { threads: omitKey(threads) } : {}),
    ...(pullRequests ? { pullRequests: omitKey(pullRequests) } : {}),
    ...(issues ? { issues: omitKey(issues) } : {}),
  };
}

/** Loads the saved selections once; pages visited before it resolves win over saved ones. */
export function hydrateWorkspaceSelections() {
  if (!REMEMBERS) return Promise.resolve();
  hydration ??= loadPreferences()
    .then((preferences) => {
      selections = { ...withoutRouteKeys(preferences.workspaceSelections), ...selections };
      saved = selections;
      AppState.addEventListener("change", (status) => {
        if (status !== "active") save();
      });
    })
    .catch(() => undefined);
  return hydration;
}

export function currentWorkspaceSelections() {
  if (undecided) {
    const params = undecided.params as { environmentId: string; threadId: string };
    if (threadKind(params) !== "unknown") {
      selections = workspaceSelectionsIn([undecided], selections, { kindOf: threadKind });
      undecided = undefined;
    }
  }
  return selections;
}

/**
 * The navigation container's `onReady` and `onStateChange`: remembers the page each tab is
 * showing. The initial state, such as a cold start's reopened chat, reaches only `onReady`.
 */
export function recordWorkspaceSelections(state: NavigationState | undefined) {
  if (!REMEMBERS || !state) return;
  const routes = state.routes.slice(0, state.index + 1);
  const tab = shownTab ?? launchTab;
  selections = workspaceSelectionsIn(routes, selections, { tab, kindOf: threadKind });
  const thread = routes.findLast((route) => route.name === "Thread");
  const shown = thread?.params as { environmentId?: unknown; threadId?: unknown } | undefined;
  if (thread)
    undecided =
      tab !== "promachos" &&
      typeof shown?.environmentId === "string" &&
      typeof shown.threadId === "string" &&
      threadKind({ environmentId: shown.environmentId, threadId: shown.threadId }) === "unknown"
        ? thread
        : undefined;
  // Opening another chat, or anything from the reopened one, makes what is on screen the user's.
  if (
    reopened &&
    (!sameThread(reopened, selections.threads) || threadHasPageOpened(routes, reopened))
  ) {
    reopened = undefined;
  }
}

function sameThread(
  left: { readonly environmentId: string; readonly threadId: string },
  right: { readonly environmentId: string; readonly threadId: string } | undefined,
) {
  return left.environmentId === right?.environmentId && left.threadId === right.threadId;
}

/** Marks the chat a tab switch reopened by itself; see `threadReopenedByTab`. */
export function markWorkspaceThreadReopened(thread: WorkspaceSelections["threads"]) {
  // Only recorded navigation clears the mark, and Android records none.
  if (!REMEMBERS) return;
  reopened = thread;
  if (thread) reopenings += 1;
}

/**
 * The number of the reopening that put this chat on screen, or null when somebody opened it.
 * Nobody asked for a reopened chat, so its screen closes it when it turns out archived or
 * deleted, where a chat somebody opened shows what it has. iOS keeps a screen mounted across tab
 * switches, so what the screen learned counts for one reopening only.
 */
export function workspaceThreadReopening(environmentId: EnvironmentId, threadId: ThreadId) {
  return reopened !== undefined && sameThread(reopened, { environmentId, threadId })
    ? reopenings
    : null;
}

function environmentRemoved(environmentId: string) {
  const catalog = appAtomRegistry.get(environmentCatalog.catalogValueAtom);
  return (
    catalog.isReady &&
    !appAtomRegistry
      .get(environmentPresentations.presentationsAtom)
      .has(environmentId as EnvironmentId)
  );
}

function threadKind(thread: {
  readonly environmentId: string;
  readonly threadId: string;
}): WorkspaceThreadKind {
  return appAtomRegistry.get(promachosThreadKindAtom(thread));
}

function threadOpens(selection: { readonly environmentId: string; readonly threadId: string }) {
  if (environmentRemoved(selection.environmentId)) return false;
  const environmentId = selection.environmentId as EnvironmentId;
  const threadId = selection.threadId as ThreadId;
  return rememberedThreadReopens({
    listed: appAtomRegistry
      .get(environmentThreadShells.environmentThreadIndexAtom(environmentId))
      .has(threadId),
    removed: appAtomRegistry
      .get(environmentShell.stateValueAtom(environmentId))
      .removedAt.has(threadId),
  });
}

/**
 * Reads what `rememberedThreadReopens` decides from: the shell rows and the removals it applied.
 * A Promachos conversation is never Chats' page. One remembered by an earlier launch (no route
 * key) may be one, so it reopens only once known to be a chat; this launch recorded only chats.
 */
export const workspaceSelectionCheck: WorkspaceSelectionCheck = {
  thread: (selection) => {
    const kind = threadKind(selection);
    return (
      threadOpens(selection) &&
      (kind === "chat" || (kind === "unknown" && selection.key !== undefined))
    );
  },
  pullRequest: (selection) => !environmentRemoved(selection.environmentId),
  issue: (selection) => !environmentRemoved(selection.environmentId),
};

// Where the remembered chat was read when its screen closed. Without columns the way to another
// tab pops the chat, so its screen cannot keep the place itself.
let leftPosition:
  | (ThreadWorkGroupScrollPosition & { readonly environmentId: string; readonly threadId: string })
  | undefined;

/** Whether a closing chat screen is the remembered chat of a window without columns. */
export function workspaceThreadKeepsPosition(environmentId: EnvironmentId, threadId: ThreadId) {
  return (
    REMEMBERS &&
    selections.threads !== undefined &&
    sameThread(selections.threads, { environmentId, threadId }) &&
    !workspaceHasColumns()
  );
}

/** Called by the remembered chat's closing screen; no position means it followed the end. */
export function leaveWorkspaceThreadPosition(
  environmentId: EnvironmentId,
  threadId: ThreadId,
  position: ThreadWorkGroupScrollPosition | undefined,
) {
  leftPosition = position && { ...position, environmentId, threadId };
}

/** Where a chat the workspace reopened by itself was read; a chat somebody opened has none. */
export function workspaceThreadReturnPosition(environmentId: EnvironmentId, threadId: ThreadId) {
  return workspaceThreadReopening(environmentId, threadId) !== null &&
    leftPosition !== undefined &&
    sameThread(leftPosition, { environmentId, threadId })
    ? leftPosition
    : undefined;
}

/** Stops reopening a chat its own screen found archived or deleted. */
export function forgetWorkspaceThread(environmentId: EnvironmentId, threadId: ThreadId) {
  const { threads, ...rest } = selections;
  if (threads && sameThread(threads, { environmentId, threadId })) selections = rest;
  if (reopened && sameThread(reopened, { environmentId, threadId })) reopened = undefined;
  void updatePreferences((preferences) =>
    preferences.promachosConversation &&
    sameThread(preferences.promachosConversation, { environmentId, threadId })
      ? { promachosConversation: undefined }
      : {},
  ).catch(() => undefined);
}

/** Whether the window lays the workspace out in columns, by the rule the layout itself uses. */
export function workspaceHasColumns() {
  const metrics = currentNativeLayoutMetrics();
  const { width, height } = metrics ?? Dimensions.get("window");
  return deriveLayout({
    width,
    height,
    nativeMetrics: metrics,
    nativeWorkspace: nativeWorkspaceColumnsSupportedFor(metrics),
  }).usesSplitView;
}

/** The Settings page a bare `settings` link opens beside the list when there are columns. */
export function settingsLinkPage() {
  return REMEMBERS && workspaceHasColumns() ? rememberedSettingsPage(selections) : undefined;
}

let launchTab: NavigationTab | undefined;
// The tab on screen. A Promachos conversation must not be written as Chats' page.
let shownTab: WorkspaceTab | undefined;

/** The tab the workspace is showing, so a Promachos conversation is not remembered as a chat. */
export function noteWorkspaceShownTab(tab: WorkspaceTab) {
  shownTab = tab;
}

/** Fork: the tab a cold start without a link opens on, once `launchWorkspaceURL` has run. */
export function launchWorkspaceTab() {
  return launchTab;
}

function threadURL(thread: { readonly environmentId: string; readonly threadId: string }) {
  // createURL runs encodeURI over its path, which would encode each segment a second time.
  return `${Linking.createURL("/")}threads/${encodeURIComponent(thread.environmentId)}/${encodeURIComponent(thread.threadId)}`;
}

/**
 * Where a cold start without a link opens: the tab used last (toolboxmd/chromeria#898). A window
 * that starts with columns reopens the last chat beside the list instead of an empty detail
 * column; a compact window opens on the list. The Promachos tab reopens its last conversation.
 * It waits for the first layout metrics as long as the workspace itself does.
 */
export async function launchWorkspaceURL(): Promise<string | null> {
  const hydrated = hydrateWorkspaceSelections();
  // A notification or quick action that launched the app queues its page until navigation is ready.
  await agentNotificationLaunchRouted();
  const preferences = await loadPreferences().catch(() => null);
  const launch = resolveWorkspaceLaunch({
    launchIntent: rootNavigationPending(),
    lastTab: preferences?.lastWorkspaceTab,
    hiddenTabs: navigationCustomizationAvailable()
      ? resolveHiddenNavigationTabs(preferences?.hiddenNavigationTabs)
      : [],
    promachosConversation: preferences?.promachosConversation,
  });
  launchTab = launch.tab;
  await hydrated;
  const thread = launch.promachosConversation ?? (REMEMBERS ? selections.threads : undefined);
  if (!thread) return null;
  const knownWidth = currentNativeLayoutMetrics()?.width ?? Dimensions.get("window").width;
  if (
    !launch.promachosConversation &&
    !(Platform.OS === "ios" && Platform.isPad) &&
    knownWidth < 600
  )
    return null;
  const metrics = REMEMBERS ? firstNativeLayoutMetrics(NATIVE_METRICS_TIMEOUT_MS) : null;
  // Read the chat's cached copy while the layout metrics are still on their way.
  startOpeningEnvironmentThread(thread.environmentId as EnvironmentId, thread.threadId as ThreadId);
  await metrics;
  if (!threadOpens(thread)) return null;
  if (launch.promachosConversation) {
    // Unknown reopens it; the chat forgets it if the home turns out to have moved.
    if (appAtomRegistry.get(promachosConversationMembershipAtom(thread)) !== "out") {
      markWorkspaceThreadReopened(thread);
      return threadURL(thread);
    }
    void savePreferencesPatch({ promachosConversation: undefined }).catch(() => undefined);
    return null;
  }
  // Other tabs open on their list; Chats reopens its chat only beside the list.
  if (launch.tab !== undefined && launch.tab !== "threads") return null;
  if (!workspaceHasColumns() || threadKind(thread) !== "chat") return null;
  markWorkspaceThreadReopened(thread);
  return threadURL(thread);
}

/** Whether the workspace shows its first detail page, directly above its list. */
export function firstWorkspaceDetailOpen(navigation: RootStackNavigation) {
  const state = rootStackState(navigation);
  if (!state) return false;
  const { workspace, overlays } = workspaceRoutesOf(state.routes.slice(0, state.index + 1));
  const list = (name: string | undefined) => name === "Home" || name === "Settings";
  return overlays.length === 0 && !list(workspace.at(-1)?.name) && list(workspace.at(-2)?.name);
}
