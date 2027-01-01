import { act, createContext, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, expect, it, vi } from "vite-plus/test";

const header = vi.hoisted(() => ({
  options: {} as Record<string, unknown>,
  menus: [] as AppBarMenu[],
}));

vi.mock("react-native", () => ({
  View: (props: { readonly children?: ReactNode }) => props.children,
}));
vi.mock("gt-react-native", () => ({
  useGT: () => (text: unknown) => String(text),
  useLocale: () => "en",
  useMessages: () => (message: string) => message,
}));
vi.mock("@react-navigation/native", () => ({
  NavigationContext: createContext(undefined),
  NavigationRouteContext: createContext(undefined),
}));
// Like React Navigation's setOptions, each write merges over the screen's earlier options.
vi.mock("../../native/StackHeader", () => ({
  NativeStackScreenOptions: (props: { readonly options: Record<string, unknown> }) => {
    header.options = { ...header.options, ...props.options };
    return null;
  },
  useScreenOptionsWriter: () => null,
}));
vi.mock("./Toolbar", () => {
  const Toolbar = () => null;
  return { Toolbar: Object.assign(Toolbar, { Button: () => null, Custom: () => null }) };
});
vi.mock("./AppActivityIndicator", () => ({ AppActivityIndicator: () => null }));
vi.mock("./nativeHeaderMenu.ios", () => ({
  createNativeHeaderMenu: (menu: AppBarMenu) => {
    header.menus.push(menu);
    return null;
  },
}));
vi.mock("./ScreenHeaderButton", () => ({ ScreenHeaderButton: () => null }));
vi.mock("./useControlTheme", () => ({ useControlTheme: () => ({ colors: {} }) }));
vi.mock("../../native/NativeWorkspaceColumns", () => ({
  useNativeWorkspaceColumnsSupported: () => false,
}));
vi.mock("../../native/native-layout-metrics", () => ({ useDeviceType: () => "phone" }));
vi.mock("../../native/TitleMenuTapArea.ios", () => ({ TitleMenuTapArea: () => null }));
vi.mock("../../native/use-native-mail-search-toolbar", () => ({
  useNativeMailSearchToolbar: () => false,
}));
vi.mock("../../features/layout/AdaptiveWorkspaceLayout", () => ({
  useAdaptiveWorkspaceLayout: () => ({ layout: { usesSplitView: false } }),
}));
vi.mock("../../features/layout/useSidebarToggle", () => ({ useSidebarToggle: () => null }));
vi.mock("../../features/layout/inspector-bar-store", () => ({
  InspectorCloseContext: createContext(null),
}));
vi.mock("../../features/layout/native-mail-search-toolbar", () => ({
  createNativeMailSearchToolbarItem: () => null,
  NATIVE_MAIL_SEARCH_TOOLBAR_SUPPORTED: false,
}));
vi.mock("../../features/settings/appearance/AppearancePreferencesProvider", () => ({
  useAppearancePreferences: () => ({ themeVariables: {} }),
}));

import { AppBar, type AppBarMenu } from "./AppBar";

let root: Root | null = null;

afterEach(() => {
  if (root) act(() => root?.unmount());
  root = null;
  header.options = {};
  header.menus = [];
});

it("turns swipe-back on again when a guarded form has nothing left to lose", () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const appBarRoot = createRoot(document.createElement("div"));
  root = appBarRoot;
  const render = (guardBack: boolean) =>
    act(() =>
      appBarRoot.render(<AppBar title="Edit task" onBack={() => {}} guardBack={guardBack} />),
    );

  render(true);
  expect(header.options).toMatchObject({ gestureEnabled: false, headerBackVisible: false });

  render(false);
  expect(header.options).toMatchObject({ gestureEnabled: true, headerBackVisible: true });
});

it("drops the centered title content when the same screen moves to a chat without it", () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const appBarRoot = createRoot(document.createElement("div"));
  root = appBarRoot;
  const promachos = <AppBar title="Morning briefing" titleContent="pill" centerTitleContent />;
  const pill = { headerTitle: expect.any(Function), headerTitleAlign: "center" };

  act(() => appBarRoot.render(promachos));
  expect(header.options).toMatchObject(pill);

  act(() => appBarRoot.render(<AppBar title="Ordinary chat" centerTitleContent={false} />));
  expect(header.options).toMatchObject({
    title: "Ordinary chat",
    headerTitle: undefined,
    headerTitleAlign: undefined,
  });

  act(() => appBarRoot.render(promachos));
  expect(header.options).toMatchObject(pill);
});

it("keeps every overflowOnly action and menu reachable in one overflow menu", () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const appBarRoot = createRoot(document.createElement("div"));
  root = appBarRoot;
  const item = (id: string) => ({ id, title: id, onPress: () => {} });
  act(() =>
    appBarRoot.render(
      <AppBar
        title="Thread"
        actions={[
          { accessibilityLabel: "Files", icon: "folder", overflowOnly: true, onPress: () => {} },
        ]}
        menus={[
          { title: "Idle", icon: "moon", overflowOnly: true, items: [item("off")] },
          { title: "Git", icon: "arrow.clockwise", items: [item("review")] },
          { title: "Terminal", icon: "terminal", overflowOnly: true, items: [item("new")] },
        ]}
      />,
    ),
  );

  const [git, more, ...rest] = header.menus;
  expect(rest).toEqual([]);
  expect(git?.title).toBe("Git");
  expect(more).toMatchObject({
    icon: "ellipsis",
    items: [
      { title: "Files" },
      { title: "Idle", items: [{ id: "off" }] },
      { title: "Terminal", items: [{ id: "new" }] },
    ],
  });
});
