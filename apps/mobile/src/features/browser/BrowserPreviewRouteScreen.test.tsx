import { act, useEffect, useImperativeHandle, type ComponentProps, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PreviewTabId } from "@t3tools/contracts/preview";
import { expect, it, vi } from "vite-plus/test";
const observed = vi.hoisted(() => ({
  command: vi.fn(),
  alert: vi.fn(),
  bar: null as null | { url: string; editable: boolean; onSubmit: (value: string) => void },
}));
vi.mock("../../components/ui/useBarInset", () => ({ useContentTopInset: () => 0 }));
vi.mock("react-native", () => ({
  Platform: { OS: "android" },
  AppState: { currentState: "active", addEventListener: () => ({ remove() {} }) },
  Alert: { alert: observed.alert },
  View: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
}));
vi.mock("@react-navigation/native", () => ({
  useIsFocused: () => true,
  useNavigation: () => ({ goBack() {} }),
}));
vi.mock("@react-navigation/native-stack", () => ({
  createNativeStackNavigator: () => ({
    Navigator: ({ children }: { children: ReactNode }) => children,
    Screen: ({ children }: { children: () => ReactNode }) => children(),
  }),
}));
vi.mock("react-native-safe-area-context", () => ({
  SafeAreaView: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
  useSafeAreaInsets: () => ({ bottom: 0 }),
}));
vi.mock("../../components/ui/Menu", () => ({ Menu: () => null }));
vi.mock("./BrowserBar", () => ({
  BrowserChrome: ({
    bar,
    children,
  }: {
    bar: { url: string; editable: boolean; onSubmit: (value: string) => void };
    children: (page: { topInset: number; onScrollDirection: () => void }) => ReactNode;
  }) => {
    observed.bar = bar;
    return (
      <div>
        <input aria-label="Address" readOnly value={bar.url} />
        {children({ topInset: 0, onScrollDirection: () => {} })}
      </div>
    );
  },
}));
vi.mock("../../state/preview", () => ({ useThreadServerBrowserTabs: () => null }));
vi.mock("../settings/appearance/AppearancePreferencesProvider", () => ({
  useAppearancePreferences: () => ({ themeVariables: {} }),
}));
vi.mock("../../components/ui/Toolbar", () => ({ Toolbar: () => null }));
vi.mock("../../components/ui/SheetHeader", () => ({ SheetHeader: () => null }));
vi.mock("../../state/session", async () => {
  const Option = await import("effect/Option");
  return { usePreparedConnection: () => Option.none() };
});
vi.mock("../../components/ui/AppActivityIndicator", () => ({ AppActivityIndicator: () => null }));
vi.mock("../../components/ui/ControlPill", () => ({ ControlPill: () => null }));
vi.mock("../../components/ui/AppBar", () => ({ AppBar: () => null }));
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children?: ReactNode }) => <span>{children}</span>,
}));
vi.mock("./BrowserTabMenu", () => ({ BrowserTabMenu: () => null }));
vi.mock("./SiteHoldBanner", () => ({ SiteHoldBanner: () => null }));
vi.mock("./PreviewStreamWebView", () => ({
  PreviewStreamWebView: (props: ComponentProps<typeof PreviewStreamWebViewComponent>) => {
    useImperativeHandle(
      props.ref,
      () => ({ command: observed.command, togglePictureInPicture() {}, paste() {} }),
      [],
    );
    useEffect(() => {
      props.onStreamingChange?.(true);
      props.onControl?.({ canOperate: true, controller: "you", generation: 1, dialog: null });
    }, []);
    return null;
  },
}));
import { BrowserPreviewRouteScreen } from "./BrowserPreviewRouteScreen";
import type { PreviewStreamWebView as PreviewStreamWebViewComponent } from "./PreviewStreamWebView";
it("qualified navigation reports invalid addresses, sends normalized input and keeps it in the bar", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  observed.command.mockClear();
  observed.alert.mockClear();
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const errors: unknown[] = [];
  const error = (event: ErrorEvent) => {
    errors.push(event.error);
    event.preventDefault();
  };
  window.addEventListener("error", error);
  try {
    await act(async () =>
      root.render(
        <BrowserPreviewRouteScreen
          route={{
            params: {
              environmentId: "source-A",
              threadId: "destination-thread",
              resource: {
                type: "preview",
                environmentId: EnvironmentId.make("destination-B"),
                threadId: ThreadId.make("destination-thread"),
                tabId: PreviewTabId.make("tab"),
                serverEpoch: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
              },
            },
          }}
        />,
      ),
    );
    const bar = () => observed.bar!;
    expect(bar().editable).toBe(true);
    for (const value of ["http://", "file:///private/test"]) {
      await act(async () => bar().onSubmit(value));
      expect(observed.command).not.toHaveBeenCalled();
      expect(observed.alert).toHaveBeenLastCalledWith(
        "Could not open this address",
        "Enter an http or https URL.",
      );
    }
    expect(errors).toEqual([]);
    await act(async () => bar().onSubmit("localhost:3000"));
    expect(observed.command.mock.calls).toEqual([
      [{ type: "navigate", url: "http://localhost:3000/" }],
    ]);
    expect(container.querySelector<HTMLInputElement>('input[aria-label="Address"]')!.value).toBe(
      "http://localhost:3000/",
    );
  } finally {
    await act(async () => root.unmount());
    window.removeEventListener("error", error);
    container.remove();
    vi.unstubAllGlobals();
  }
});
