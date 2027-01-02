import * as SecureRandom from "effect/crypto/SecureRandom";
import type { ThreadListRowItem } from "../threads/threadList";
import type { QueuedThreadMessage } from "../../state/thread-outbox-model";
import type { WorkspaceListHeaderProps } from "../layout/workspace/WorkspaceListHeader.types";
import { RegistryContext } from "@effect/atom-react";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ShellSnapshot } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { EnvironmentThreadSearchMatch } from "@t3tools/client-runtime/state/thread-search";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { act, type ComponentProps, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vite-plus/test";
import {
  v2ShellSnapshot,
  v2ThreadShell,
} from "../../../../../packages/client-runtime/src/state/orchestrationV2TestFixtures";

const state = vi.hoisted(() => ({
  container: ({ children }: { children?: ReactNode }) => children ?? null,
  snapshots: undefined as
    | ((id: EnvironmentId) => Atom.Writable<OrchestrationV2ShellSnapshot | null>)
    | undefined,
  hiddenTags: undefined as
    | ((id: EnvironmentId) => Atom.Writable<ReadonlyArray<string> | null>)
    | undefined,
  matches: [] as EnvironmentThreadSearchMatch[],
  launches: [] as QueuedThreadMessage[],
  listRenders: 0,
  selected: [] as string[],
}));

vi.mock("../../components/ui/AppBar", () => ({ AppBar: () => null }));
vi.mock("../../components/ui/AppSymbol", () => ({ SymbolView: () => null }));
vi.mock("expo-crypto", () => ({
  randomUUID: () => SecureRandom.uuidV4Unsafe(),
  getRandomBytes: (length: number) => globalThis.crypto.getRandomValues(new Uint8Array(length)),
}));
vi.mock("expo", () => ({ requireOptionalNativeModule: () => null }));
vi.mock("expo-network", () => ({ getNetworkStateAsync: async () => ({ isConnected: true }) }));
vi.mock("expo-device", () => ({
  manufacturer: null,
  modelName: null,
  osName: null,
  osVersion: null,
}));
vi.mock("expo-blur", () => ({ BlurView: () => null }));
vi.mock("expo-constants", () => ({ default: { expoConfig: { extra: {} } } }));
vi.mock("expo-glass-effect", () => ({
  GlassView: () => null,
  isGlassEffectAPIAvailable: () => false,
}));
vi.mock("expo-secure-store", () => ({
  getItemAsync: async () => null,
  setItemAsync: async () => {},
  deleteItemAsync: async () => {},
}));
vi.mock("react-native-keyboard-controller", () => ({ useKeyboardState: () => false }));
vi.mock("uniwind", () => ({ withUniwind: (component: unknown) => component }));
vi.mock("../../components/ui/Toast", () => ({ toast: () => {}, ToastViewport: () => null }));
vi.mock("../threads/threadListAnimations", () => ({ THREAD_LIST_ROW_LAYOUT: undefined }));
vi.mock("../threads/ThreadListSelectionBar", () => ({
  useThreadListSelection: () => ({
    selectionMode: false,
    selectedThreadKeys: new Set(),
    startSelection: () => {},
    toggleSelection: () => {},
    cancelSelection: () => {},
    selectionBar: null,
  }),
}));
vi.mock("./ThreadUndoNotice", () => ({ ThreadUndoNotice: () => null }));
vi.mock("./HostPressureBanner", () => ({ HostPressureBanner: () => null }));
vi.mock("../threads/ThreadHostPressureIcon", () => ({
  ThreadHostPressureIcon: () => null,
  showThreadHostPressureNote: () => {},
  useThreadHostPressureNote: () => null,
}));
// No older settled shelf here: every thread under test is loaded.
vi.mock("../../state/olderSettledShelf", () => ({
  useOlderSettledShelf: () => ({
    environments: new Map(),
    visibleCount: 0,
    pages: new Map(),
    grow: () => {},
    isListed: () => true,
    unloadedCount: () => 0,
    loading: false,
    failed: false,
    retry: () => {},
  }),
  useOlderSettledShelfGrowth: () => {},
}));
vi.mock("react-native", () => ({
  AppState: {
    currentState: "active",
    addEventListener: () => ({ remove: () => undefined }),
  },
  Platform: { OS: "ios" },
  View: state.container,
  ScrollView: state.container,
  useWindowDimensions: () => ({ width: 390, height: 844 }),
}));
vi.mock("@react-navigation/native", () => ({
  useFocusEffect: () => undefined,
  useNavigation: () => ({
    isFocused: () => true,
    navigate: () => undefined,
  }),
}));
vi.mock("react-native-screens", () => ({ ScrollViewMarker: state.container }));
vi.mock("react-native-gesture-handler", () => ({
  GestureDetector: state.container,
  useNativeGesture: () => null,
}));
vi.mock("react-native-safe-area-context", () => ({
  useSafeAreaInsets: () => ({ top: 0, bottom: 0, left: 0, right: 0 }),
}));
const legendList = vi.hoisted(
  () =>
    (props: {
      data: readonly ThreadListRowItem[];
      renderItem: (input: { item: ThreadListRowItem }) => ReactNode;
    }) => {
      state.listRenders++;
      return props.data.map((item) => <div key={item.key}>{props.renderItem({ item })}</div>);
    },
);
vi.mock("@legendapp/list/react-native", () => ({ LegendList: legendList }));
vi.mock("@legendapp/list/reanimated", () => ({ AnimatedLegendList: legendList }));
vi.mock("../../native/native-layout-metrics", () => ({
  useDeviceType: () => "phone",
  useNativeColumnLayoutMetrics: () => null,
  useNativeLayoutMetrics: () => null,
}));
vi.mock("../../native/native-glass", () => ({ NATIVE_LIQUID_GLASS_SUPPORTED: false }));
vi.mock("../../native/NativeWorkspaceColumns", () => ({
  useNativeWorkspaceColumnsSupported: () => false,
}));
vi.mock("../../native/StackHeader", () => ({ NativeStackScreenOptions: () => null }));
vi.mock("../../components/ui/Toolbar", () => ({
  Toolbar: Object.assign(state.container, { Button: () => null }),
}));
vi.mock("../../components/ui/useBarInset", () => ({ useContentTopInset: () => 0 }));
vi.mock("../../components/ui/useAndroidControlSizing", () => ({
  useAndroidControlSizing: () => ({ fabClearance: 0 }),
}));
vi.mock("../../components/ui/AppActivityIndicator", () => ({ AppActivityIndicator: () => null }));
vi.mock("../../components/ui/FloatingActionButton", () => ({ FloatingActionButton: () => null }));
vi.mock("../../components/ui/EmptyState", () => ({ EmptyState: () => <div>No matches</div> }));
vi.mock("../layout/workspace/WorkspaceListEmptyDetail", () => ({
  WorkspaceListEmptyDetail: () => null,
}));
vi.mock("../layout/AdaptiveWorkspaceLayout", () => ({
  useAdaptiveWorkspaceLayout: () => ({
    layout: { usesSplitView: false },
    panes: {},
  }),
  useWorkspacePaneState: () => ({ primarySidebarSearchQuery: "" }),
}));
vi.mock("../layout/workspace/WorkspaceTabsContext", () => ({
  useWorkspaceTabs: () => null,
  useWorkspaceTabControls: () => null,
  useWorkspaceTabsSelector: () => undefined,
}));
vi.mock("../layout/workspace/useSelectWorkspaceTab", () => ({
  useSelectWorkspaceTab: () => () => {},
}));
vi.mock("../updates/app-updates", () => ({
  checkForAppUpdateOnLaunch: () => undefined,
  startAppUpdateForegroundRecheck: () => undefined,
}));
vi.mock("./AndroidHomeFab", () => ({ AndroidHomeFabLayout: state.container }));
vi.mock("./WorkspaceConnectionTitle", () => ({ getConnectionAwareBrandHeaderOptions: () => ({}) }));
vi.mock("./FabScrollContext", async () => ({
  FabTopContext: (await import("react")).createContext<number | undefined>(undefined),
  useFabScroll: () => undefined,
}));
vi.mock("../settings/appearance/AppearancePreferencesProvider", () => ({
  useAndroidFloatingTabs: () => false,
}));
vi.mock("./ThreadListFilters", () => ({ ThreadListFilters: () => null }));
vi.mock("./thread-swipe-actions", () => ({
  SwipeableScrollGateProvider: state.container,
  useSwipeableScrollGate: () => ({ swipeEnabled: false, scrollGateHandlers: {} }),
}));
vi.mock("./useThreadListActions", () => ({ useThreadListActions: () => ({}) }));
vi.mock("./usePendingTaskListActions", () => ({ usePendingTaskListActions: () => ({}) }));
vi.mock("../layout/workspace/useSelectWorkspaceDetail", () => ({
  useSelectWorkspaceDetail:
    () => (detail: { readonly params: { environmentId: string; threadId: string } }) => {
      state.selected = [detail.params.environmentId, detail.params.threadId];
    },
}));
vi.mock("./home-list-options", () => ({
  useHomeListOptions: () => ({
    threadSortOrder: "updated_at",
    setThreadSortOrder: () => {},
    options: {
      selectedEnvironmentId: null,
      selectedProjectKey: null,
      projectSortOrder: "updated_at",
      projectGroupingMode: "separate",
    },
  }),
}));
vi.mock("../layout/workspace/WorkspaceListHeader", () => ({
  WorkspaceListHeader: ({ search }: WorkspaceListHeaderProps) => (
    <>
      <button onClick={() => search.onChangeText("Remote audit")}>Title search</button>
      <button onClick={() => search.onChangeText("contents")}>Content search</button>
      <button onClick={() => search.onChangeText("")}>Clear search</button>
    </>
  ),
}));
vi.mock("../../state/threads", async () => {
  const { Atom } = await import("effect/reactivity");
  const Option = await import("effect/Option");
  const { PrimaryConnectionTarget } =
    await import("../../../../../packages/client-runtime/src/connection/model");
  const { createEnvironmentThreadShellAtoms } =
    await import("../../../../../packages/client-runtime/src/state/threadShell");
  const { v2ShellSnapshot } =
    await import("../../../../../packages/client-runtime/src/state/orchestrationV2TestFixtures");
  const { EnvironmentId } = await import("@t3tools/contracts/baseSchemas");
  const snapshots = Atom.family((_id: EnvironmentId) =>
    Atom.make<OrchestrationV2ShellSnapshot | null>(v2ShellSnapshot),
  );
  state.snapshots = snapshots;
  const hiddenTags = Atom.family((_id: EnvironmentId) =>
    Atom.make<ReadonlyArray<string> | null>(null),
  );
  state.hiddenTags = hiddenTags;
  const shells = createEnvironmentThreadShellAtoms({
    connectionPhaseAtom: () => Atom.make("connected" as const),
    shellStateAtom: () => Atom.make({ status: "live" as const, removedAt: new Map() }),
    threadFamilyAtom: () => Atom.make(AsyncResult.initial()),
    snapshotAtom: snapshots,
    hiddenThreadTagsAtom: hiddenTags,
    threadGroupsEnabledAtom: () => Atom.make(false),
    catalogValueAtom: Atom.make({
      isReady: true,
      entries: new Map(
        ["destination", "other"].map((value) => {
          const environmentId = EnvironmentId.make(value);
          return [
            environmentId,
            {
              enabled: true,
              profile: Option.none(),
              target: new PrimaryConnectionTarget({
                environmentId,
                label: value,
                httpBaseUrl: "https://example.test",
                wsBaseUrl: "wss://example.test",
              }),
            },
          ];
        }),
      ),
    }),
  });
  return {
    startOpeningEnvironmentThread: () => {},
    environmentThreadShells: shells,
    steadyNavigationThreadShellsAtom: shells.navigationThreadShellsAtom,
    steadyLiveNavigationThreadShellsAtom: shells.liveNavigationThreadShellsAtom,
    searchThreadShellsAtom: shells.liveNavigationThreadShellsAtom,
    useThreadListOnScreen: () => {},
  };
});
vi.mock("../../state/entities", () => ({ useProjects: () => [] }));
vi.mock("../../state/promachos-home", async () => {
  const { Atom } = await import("effect/reactivity");
  return { promachosHomeRefsAtom: Atom.make([]) };
});
vi.mock("../../state/workspace", () => ({
  useWorkspaceState: () => ({ environments: [], state: { hasConnections: true } }),
}));
vi.mock("../../state/use-remote-environment-registry", () => ({
  useSavedRemoteConnections: () => ({ savedConnectionsById: {} }),
  useSavedEnvironmentLabels: () => NO_ENVIRONMENT_LABELS,
}));
const NO_ENVIRONMENT_LABELS = new Map();
vi.mock("../../state/use-pending-new-tasks", async () => {
  const { withLaunchingThreads } = await vi.importActual<
    typeof import("../../state/pending-thread-creation")
  >("../../state/pending-thread-creation");
  return {
    usePendingNewTasks: () => [],
    // The real placement of creations the outbox is sending, over this test's queue.
    useLaunchingThreads: (threads: Parameters<typeof withLaunchingThreads>[0]["threads"]) =>
      withLaunchingThreads({ threads, launches: state.launches, hiddenThreadKeys: new Set() }),
  };
});
vi.mock("../../state/use-thread-outbox", () => ({ useQueuedThreadKeys: () => new Set() }));
vi.mock("../../state/queries", () => ({
  useThreadSearch: (_environmentIds: unknown, query: string) => ({
    matches: state.matches,
    query: query.trim(),
    isPending: false,
  }),
}));
vi.mock("../../state/thread-order", () => ({ usePendingThreadOrder: () => null }));
vi.mock("../../state/presentation", async () => {
  const { Atom } = await import("effect/reactivity");
  const ids = new Set(["destination", "other"]);
  return {
    threadListSnoozePresetsAtom: Atom.make(new Map()),
    threadListEnvironmentsAtom: Atom.make({
      providersByEnvironmentId: new Map(),
      machineByEnvironmentId: new Map(),
      settlementEnvironmentIds: ids,
      snoozeEnvironmentIds: ids,
      snoozePresetsByEnvironmentId: new Map(),
      pinningEnvironmentIds: ids,
      autoSettleOptOutEnvironmentIds: ids,
      pinReorderEnvironmentIds: ids,
      activeReorderEnvironmentIds: ids,
      titleRegenerationEnvironmentIds: ids,
    }),
  };
});
vi.mock("../threads/thread-provider-instance", () => ({
  useThreadRowProviderInstanceResolver: () => () => null,
}));
vi.mock("../threads/use-open-thread-pull-requests", () => ({
  useOpenThreadPullRequests: () => undefined,
}));
vi.mock("../threads/use-thread-list-shelf-preferences", () => ({
  useThreadListShelfPreferences: () => ({
    loaded: true,
    workingShelfEnabled: false,
    settledShelfExpanded: true,
    snoozedShelfExpanded: true,
    promachosShelfExpanded: true,
  }),
}));
vi.mock("../keyboard/threadKeyboardShortcuts", () => ({ useThreadJumpShortcuts: () => undefined }));
vi.mock("../threads/thread-list-items", () => ({
  ThreadListRow: (props: {
    thread: { environmentId: string; id: string; title: string };
    canMoveUp: boolean;
    canMoveDown: boolean;
    onSelectThread: (thread: unknown) => void;
  }) => (
    <button
      data-thread={`${props.thread.environmentId}:${props.thread.id}`}
      data-moves={`${props.canMoveUp}:${props.canMoveDown}`}
      onClick={() => props.onSelectThread(props.thread)}
    >
      {props.thread.title}
    </button>
  ),
  ThreadListPendingRow: () => null,
  ThreadListSettledShelfHeader: () => null,
  ThreadListShowMoreRow: () => null,
  ThreadListSnoozedShelfHeader: () => null,
  ThreadListV2PromachosShelfHeader: () => null,
  ThreadListWorkingShelfHeader: () => null,
}));

import { HomeRouteScreen } from "./HomeRouteScreen";
import { environmentThreadShells } from "../../state/threads";
import { HomeScreen } from "./HomeScreen";
import { recordHomeFocus, recordHomeTransitionEnd } from "./home-route-visibility";
import { presentThreadShell } from "@t3tools/client-runtime/state/models";

const destination = EnvironmentId.make("destination");
const other = EnvironmentId.make("other");
const rawChild = {
  ...v2ThreadShell,
  id: ThreadId.make("same-id"),
  title: "Remote audit",
  projectId: ProjectId.make("project"),
  delegatedFrom: {
    environmentId: EnvironmentId.make("offline-parent"),
    threadId: ThreadId.make("parent"),
    title: "Parent",
  },
};
const rawFork = {
  ...rawChild,
  id: ThreadId.make("fork"),
  title: "User fork",
  lineage: {
    ...rawChild.lineage,
    parentThreadId: rawChild.id,
    relationshipToParent: "fork" as const,
  },
};
let registry: AtomRegistry.AtomRegistry;
let root: Root;
let container: HTMLDivElement;

beforeEach(() => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  registry = AtomRegistry.make();
  state.matches = [];
  state.launches = [];
  state.listRenders = 0;
  state.selected = [];
  registry.set(state.snapshots!(destination), {
    ...v2ShellSnapshot,
    threads: [
      rawChild,
      rawFork,
      { ...rawChild, id: ThreadId.make("archived"), archivedAt: rawChild.createdAt },
      {
        ...rawChild,
        id: ThreadId.make("local-child"),
        lineage: { ...rawChild.lineage, relationshipToParent: "subagent" },
      },
    ],
  });
  registry.set(state.snapshots!(other), {
    ...v2ShellSnapshot,
    threads: [{ ...rawChild, title: "Other destination" }],
  });
  container = document.createElement("div");
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  registry.dispose();
});
function mount() {
  act(() =>
    root.render(
      <RegistryContext.Provider value={registry}>
        <HomeRouteScreen />
      </RegistryContext.Provider>,
    ),
  );
}
function click(label: string) {
  const button = [...container.querySelectorAll("button")].find(
    (element) => element.textContent === label,
  );
  expect(button).toBeDefined();
  act(() => button!.click());
}
function rows() {
  return [...container.querySelectorAll("[data-thread]")].map((row) =>
    row.getAttribute("data-thread"),
  );
}

it("phone title/content search finds qualified offline children and restores navigation on clear", () => {
  mount();
  const navigation = ["destination:fork"];
  expect(new Set(rows())).toEqual(new Set(navigation));
  click("Title search");
  expect(rows()).toEqual(["destination:same-id"]);
  click("Remote audit");
  expect(state.selected).toEqual(["destination", "same-id"]);
  state.matches = [
    {
      environmentId: other,
      threadId: rawChild.id,
      source: "assistant",
      snippet: "contents",
    } as EnvironmentThreadSearchMatch,
  ];
  click("Content search");
  expect(rows()).toEqual(["other:same-id"]);
  click("Clear search");
  expect(new Set(rows())).toEqual(new Set(navigation));
});

it("phone lists a creation the outbox is sending before its thread arrives, also while searching", () => {
  state.launches = [
    {
      environmentId: destination,
      threadId: ThreadId.make("launching"),
      messageId: MessageId.make("launching-message"),
      commandId: CommandId.make("launching-command"),
      text: "Remote audit follow-up",
      attachments: [],
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.6-sol" },
      runtimeMode: "full-access",
      creation: {
        projectId: ProjectId.make("project"),
        workspaceMode: "local",
        branch: null,
        worktreePath: null,
      },
      createdAt: "2026-08-24T12:00:00.000Z",
    },
  ];
  mount();
  expect(rows()).toContain("destination:launching");
  click("Title search");
  expect(rows()).toContain("destination:launching");
});

it("phone keeps the visibility subscription guard while searching", () => {
  mount();
  click("Title search");
  act(() => recordHomeTransitionEnd(true, false));
  const before = state.listRenders;
  act(() =>
    registry.set(state.snapshots!(destination), {
      ...v2ShellSnapshot,
      threads: [{ ...rawChild, title: "Remote audit refreshed" }, rawFork],
    }),
  );
  expect(state.listRenders).toBe(before);
  act(() => recordHomeFocus());
  expect(rows()).toEqual(["destination:same-id"]);
  expect(container.textContent).toContain("Remote audit refreshed");
});

it("HomeScreen excludes local children from search even when given full shells", () => {
  const local = {
    ...rawChild,
    lineage: { ...rawChild.lineage, relationshipToParent: "subagent" as const },
  };
  const shells = [rawChild, local].map((raw) => presentThreadShell(destination, raw));
  const props = {
    projects: [],
    projectScopes: [],
    threads: shells,
    navigationThreads: [],
    pendingTasks: [],
    catalogState: { hasConnections: true },
    savedConnectionsById: {},
    environments: [],
    searchQuery: "Remote audit",
    selectedEnvironmentId: null,
    selectedProjectKey: null,
    projectGroupingMode: "separate",
  } as unknown as ComponentProps<typeof HomeScreen>;
  act(() =>
    root.render(
      <RegistryContext.Provider value={registry}>
        <HomeScreen {...props} />
      </RegistryContext.Provider>,
    ),
  );
  expect(rows()).toEqual(["destination:same-id"]);
});

it("HomeScreen move availability stays based on default navigation during search", () => {
  const child = presentThreadShell(destination, rawChild);
  const fork = presentThreadShell(destination, rawFork);
  const props = {
    projects: [],
    projectScopes: [],
    threads: [child, fork],
    navigationThreads: [fork],
    pendingTasks: [],
    catalogState: { hasConnections: true },
    savedConnectionsById: {},
    environments: [],
    searchQuery: "User fork",
    selectedEnvironmentId: null,
    selectedProjectKey: null,
    projectGroupingMode: "separate",
  } as unknown as ComponentProps<typeof HomeScreen>;
  act(() =>
    root.render(
      <RegistryContext.Provider value={registry}>
        <HomeScreen {...props} />
      </RegistryContext.Provider>,
    ),
  );
  expect(rows()).toEqual(["destination:fork"]);
  expect(container.querySelector("[data-thread]")?.getAttribute("data-moves")).toBe("false:false");
});

it("phone default navigation does not rebuild for hidden-child shell updates", () => {
  mount();
  const before = state.listRenders;
  act(() =>
    registry.set(state.snapshots!(destination), {
      ...v2ShellSnapshot,
      threads: [
        rawChild,
        rawFork,
        {
          ...rawChild,
          id: ThreadId.make("local-child"),
          title: "Remote audit refreshed",
          lineage: { ...rawChild.lineage, relationshipToParent: "subagent" },
        },
      ],
    }),
  );
  expect(new Set(rows())).toEqual(new Set(["destination:fork"]));
  expect(state.listRenders).toBe(before);
});

it("phone title and content search keep tagged threads hidden while raw shells retain them", () => {
  registry.set(state.snapshots!(destination), {
    ...v2ShellSnapshot,
    threads: [
      { ...v2ThreadShell, id: ThreadId.make("visible"), title: "Remote audit visible" },
      {
        ...v2ThreadShell,
        id: ThreadId.make("hidden"),
        title: "Remote audit hidden",
        tags: ["private"],
      },
    ],
  });
  registry.set(state.hiddenTags!(destination), ["private"]);
  expect(
    registry.get(environmentThreadShells.threadShellsAtom).some((thread) => thread.id === "hidden"),
  ).toBe(true);
  mount();
  expect(rows()).toEqual(["destination:visible"]);
  click("Title search");
  expect(rows()).toEqual(["destination:visible"]);
  state.matches = ["visible", "hidden"].map(
    (id) =>
      ({
        environmentId: destination,
        threadId: ThreadId.make(id),
        source: "assistant",
        snippet: "contents",
      }) as EnvironmentThreadSearchMatch,
  );
  click("Content search");
  expect(rows()).toEqual(["destination:visible"]);
  click("Clear search");
  expect(rows()).toEqual(["destination:visible"]);
});
