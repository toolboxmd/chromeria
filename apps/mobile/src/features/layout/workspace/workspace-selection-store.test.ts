import * as NodeModule from "node:module";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it, vi } from "vite-plus/test";

const requireFromNative = NodeModule.createRequire(
  NodeModule.createRequire(import.meta.url).resolve("@react-navigation/native/package.json"),
);
const { getStateFromPath } = requireFromNative("@react-navigation/core") as {
  readonly getStateFromPath: typeof import("@react-navigation/native").getStateFromPath;
};

const ENVIRONMENT_ID = "environment-1";
const MCP_THREAD_ID = "mcp:7b5c0f3e-2a41-4c8e-9d6b-1f2e3a4b5c6d";

const platform = vi.hoisted(() => ({ OS: "ios" }));
vi.mock("react-native", () => ({
  AppState: { addEventListener: vi.fn() },
  Dimensions: { get: () => ({ width: 1180, height: 820 }) },
  Platform: platform,
}));
// The real createURL, configured as a development build with the dev scheme.
const expoLinking = await vi.hoisted(async () => {
  const { createRequire } = await import("node:module");
  const packageJson = createRequire(import.meta.url).resolve("expo-linking/package.json");
  return {
    createURL: packageJson.replace(/package\.json$/, "build/createURL.js"),
    modulesCore: createRequire(packageJson).resolve("expo-modules-core"),
  };
});
vi.mock(expoLinking.modulesCore, () => ({
  Platform: { select: (options: { readonly ios?: unknown }) => options.ios },
}));
vi.mock("expo-constants", () => ({
  default: { executionEnvironment: "bare", expoConfig: { scheme: "t3code-dev" } },
  ExecutionEnvironment: { Bare: "bare", Standalone: "standalone", StoreClient: "storeClient" },
}));
vi.mock("expo/internal/bundle-origin", () => ({ getBundleOrigin: () => null }));
vi.mock("expo-linking", () => import(expoLinking.createURL));
const saved = vi.hoisted(() => ({
  launch: { lastWorkspaceTab: "threads" } as Record<string, unknown>,
  updated: undefined as unknown,
}));
vi.mock("../../../persistence/imperative", () => ({
  loadPreferences: async () => ({
    workspaceSelections: { threads: { environmentId: ENVIRONMENT_ID, threadId: MCP_THREAD_ID } },
    ...saved.launch,
  }),
  savePreferencesPatch: async () => undefined,
  updatePreferences: async (transform: (current: Record<string, unknown>) => unknown) => {
    saved.updated = transform(saved.launch);
  },
}));
vi.mock("../../../native/native-layout-metrics", () => ({
  currentNativeLayoutMetrics: () => null,
  firstNativeLayoutMetrics: async () => null,
}));
vi.mock("../../../native/NativeWorkspaceColumns", () => ({
  NATIVE_METRICS_TIMEOUT_MS: 0,
  nativeWorkspaceColumnsSupportedFor: () => true,
}));
vi.mock("../../../lib/layout", () => ({ deriveLayout: () => ({ usesSplitView: true }) }));
// The environment catalog has not loaded yet, as on a cold start.
vi.mock("../../../connection/catalog", () => ({
  environmentCatalog: { catalogValueAtom: { isReady: false } },
}));
vi.mock("../../../state/presentation", () => ({ environmentPresentations: {} }));
vi.mock("../../../state/atom-registry", () => ({
  appAtomRegistry: { get: (atom: unknown) => atom },
}));
// The shell has loaded without a row for the chat: it leaves an idle subagent out.
vi.mock("../../../state/shell", () => ({
  environmentShell: { stateValueAtom: () => ({ removedAt: new Map() }) },
}));
vi.mock("../../../state/threads", () => ({
  environmentThreadShells: { environmentThreadIndexAtom: () => new Map() },
  startOpeningEnvironmentThread: vi.fn(),
}));

vi.mock("../../agent-awareness/notificationNavigation", () => ({
  agentNotificationLaunchRouted: async () => undefined,
}));
vi.mock("../../../lib/rootNavigation", () => ({ rootNavigationPending: () => false }));
const home = vi.hoisted(() => ({
  membership: "unknown",
  kinds: new Map<string, "promachos" | "chat" | "unknown">(),
}));
vi.mock("../../promachos/promachosLaunch", () => ({
  promachosConversationMembershipAtom: () => home.membership,
  promachosThreadKindAtom: (thread: { readonly threadId: string }) =>
    home.kinds.get(thread.threadId) ?? "unknown",
}));

import {
  currentWorkspaceSelections,
  forgetWorkspaceThread,
  recordWorkspaceSelections,
  launchWorkspaceTab,
  launchWorkspaceURL,
  workspaceSelectionCheck,
  workspaceThreadReopening,
} from "./workspace-selection-store";

it("reopens a remembered chat whose id has reserved characters at that same chat", async () => {
  home.kinds = new Map([[MCP_THREAD_ID, "chat"]]);
  const url = await launchWorkspaceURL();
  home.kinds = new Map();
  expect(url).not.toBeNull();

  const state = getStateFromPath(url!.replace(/^t3code-dev:\/\//, ""), {
    screens: { Thread: "threads/:environmentId/:threadId" },
  });

  expect(state?.routes.at(-1)).toMatchObject({
    name: "Thread",
    params: { environmentId: ENVIRONMENT_ID, threadId: MCP_THREAD_ID },
  });
});

it("reopens the tab used last, and the Promachos tab its last conversation", async () => {
  saved.launch = {
    lastWorkspaceTab: "promachos",
    promachosConversation: { environmentId: ENVIRONMENT_ID, threadId: "promachos-chat" },
  };
  expect(await launchWorkspaceURL()).toMatch(/threads\/environment-1\/promachos-chat$/);
  expect(launchWorkspaceTab()).toBe("promachos");

  // Another device moved the home away from that conversation: the tab opens on its list.
  home.membership = "out";
  expect(await launchWorkspaceURL()).toBeNull();
  expect(launchWorkspaceTab()).toBe("promachos");
  home.membership = "unknown";

  // Another tab opens on its list, not beside the last chat.
  saved.launch = { lastWorkspaceTab: "issues" };
  expect(await launchWorkspaceURL()).toBeNull();
  expect(launchWorkspaceTab()).toBe("issues");
});

it("keeps Chats' own thread over a Promachos conversation, also before its home is known", () => {
  const route = (threadId: string) => ({
    key: `Thread-${threadId}`,
    name: "Thread",
    params: { environmentId: ENVIRONMENT_ID, threadId },
  });
  const record = (threadId: string) =>
    recordWorkspaceSelections({
      index: 1,
      routes: [{ key: "home", name: "Home" }, route(threadId)],
    } as never);
  home.kinds = new Map([
    ["own-chat", "chat"],
    ["home-chat", "promachos"],
  ]);
  record("own-chat");
  expect(currentWorkspaceSelections().threads).toMatchObject({ threadId: "own-chat" });

  // A notification opens a conversation while its home is unknown, as with a machine offline.
  record("linked");
  expect(currentWorkspaceSelections().threads).toMatchObject({ threadId: "own-chat" });
  home.kinds.set("linked", "promachos");
  expect(currentWorkspaceSelections().threads).toMatchObject({ threadId: "own-chat" });

  // A chat outside the home, or any chat with the Promachos tab hidden, is Chats' page once known.
  record("later");
  home.kinds.set("later", "chat");
  expect(currentWorkspaceSelections().threads).toMatchObject({
    threadId: "later",
    key: "Thread-later",
  });
  home.kinds = new Map();
});

it("never reopens a Promachos conversation as the Chats page", async () => {
  // Remembered by an older build, or by a link opened before the home was known.
  saved.launch = { lastWorkspaceTab: "threads" };
  const remembered = { environmentId: ENVIRONMENT_ID, threadId: MCP_THREAD_ID };
  home.kinds = new Map([[MCP_THREAD_ID, "unknown"]]);
  expect(workspaceSelectionCheck.thread(remembered)).toBe(false);
  expect(await launchWorkspaceURL()).toBeNull();
  home.kinds.set(MCP_THREAD_ID, "promachos");
  expect(workspaceSelectionCheck.thread({ ...remembered, key: "Thread-1" })).toBe(false);
  // A home thread with the Promachos tab hidden is an ordinary chat and reopens.
  home.kinds.set(MCP_THREAD_ID, "chat");
  expect(workspaceSelectionCheck.thread(remembered)).toBe(true);
  // This launch recorded it as a chat; its row has since left the shell.
  home.kinds.set(MCP_THREAD_ID, "unknown");
  expect(workspaceSelectionCheck.thread({ ...remembered, key: "Thread-1" })).toBe(true);
  home.kinds = new Map();
});

it("forgets the saved Promachos conversation with the reopened chat its screen closed", async () => {
  const conversation = { environmentId: ENVIRONMENT_ID, threadId: "promachos-chat" };
  saved.launch = { lastWorkspaceTab: "promachos", promachosConversation: conversation };
  await launchWorkspaceURL();
  expect(
    workspaceThreadReopening(ENVIRONMENT_ID as EnvironmentId, "promachos-chat" as ThreadId),
  ).not.toBeNull();

  forgetWorkspaceThread(ENVIRONMENT_ID as EnvironmentId, "another-chat" as ThreadId);
  expect(saved.updated).toEqual({});
  forgetWorkspaceThread(ENVIRONMENT_ID as EnvironmentId, "promachos-chat" as ThreadId);
  expect(saved.updated).toEqual({ promachosConversation: undefined });
});

it("marks no reopened chat on Android, where no navigation would clear the mark", async () => {
  platform.OS = "android";
  vi.resetModules();
  const store = await import("./workspace-selection-store");
  saved.launch = {
    lastWorkspaceTab: "promachos",
    promachosConversation: { environmentId: ENVIRONMENT_ID, threadId: "promachos-chat" },
  };
  expect(await store.launchWorkspaceURL()).toMatch(/threads\/environment-1\/promachos-chat$/);
  expect(
    store.workspaceThreadReopening(ENVIRONMENT_ID as EnvironmentId, "promachos-chat" as ThreadId),
  ).toBeNull();
});
