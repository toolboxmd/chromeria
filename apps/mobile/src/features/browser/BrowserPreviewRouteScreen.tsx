import { SheetHeader } from "../../components/ui/SheetHeader";
import { AppActivityIndicator } from "../../components/ui/AppActivityIndicator";
import * as Dialog from "../../components/ui/Dialog";
import { useIsFocused, useNavigation, type StaticScreenProps } from "@react-navigation/native";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { PreviewViewerResource } from "@t3tools/contracts/preview";
import { normalizePreviewUrl, previewPdfAssetUrl } from "@t3tools/shared/preview";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import { msg, useGT, useMessages } from "gt-react-native";
import { useCallback, useEffect, useRef, useState } from "react";
import { AppState, Platform, View } from "react-native";
import { SafeAreaView, useSafeAreaInsets } from "react-native-safe-area-context";
import { ControlPill } from "../../components/ui/ControlPill";
import { Menu } from "../../components/ui/Menu";
import { useContentTopInset } from "../../components/ui/useBarInset";

import { useAppForeground } from "../../lib/appState";
import { useThreadServerBrowserTabs } from "../../state/preview";
import { usePreparedConnection } from "../../state/session";
import { useAppearancePreferences } from "../settings/appearance/AppearancePreferencesProvider";
import { BrowserChrome } from "./BrowserBar";
import { BrowserTabMenu } from "./BrowserTabMenu";
import { SiteHoldBanner } from "./SiteHoldBanner";
import { browserTabTitle, browserTabUrl, latestBrowserTab } from "./browserTabs";
import {
  PreviewStreamWebView,
  type PreviewPictureInPictureState,
  type PreviewStreamRef,
} from "./PreviewStreamWebView";

const decodePreviewViewerResource = Schema.decodeUnknownOption(PreviewViewerResource);

const NO_PICTURE_IN_PICTURE: PreviewPictureInPictureState = { supported: false, active: false };

type BrowserPreviewRouteScreenProps = StaticScreenProps<{
  readonly environmentId: string;
  readonly threadId: string;
  readonly tabId?: string;
  readonly resource?: PreviewViewerResource;
}>;

export function BrowserPreviewRouteScreen({ route }: BrowserPreviewRouteScreenProps) {
  const navigation = useNavigation();
  const onClose = useCallback(() => navigation.goBack(), [navigation]);
  const resource =
    route.params.resource === undefined
      ? undefined
      : Option.getOrNull(decodePreviewViewerResource(route.params.resource));
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Close the navigation route when its external resource identity is invalid.
  useEffect(() => {
    if (resource === null) onClose();
  }, [resource, onClose]);
  if (resource === null) return null;
  const { environmentId, threadId } = route.params;
  if (!environmentId?.trim() || (resource === undefined && !threadId?.trim())) {
    return <BrowserUnavailableScreen onClose={onClose} />;
  }
  return resource === undefined ? (
    <BrowserPreviewScreen
      environmentId={EnvironmentId.make(environmentId)}
      threadId={ThreadId.make(threadId)}
      initialTabId={route.params.tabId ?? null}
      onClose={onClose}
    />
  ) : (
    <QualifiedBrowserPreviewScreen
      key={JSON.stringify(resource)}
      environmentId={EnvironmentId.make(route.params.environmentId)}
      resource={resource}
      onClose={onClose}
    />
  );
}

function QualifiedBrowserPreviewScreen({
  environmentId,
  resource,
  onClose,
}: {
  readonly environmentId: EnvironmentId;
  readonly resource: PreviewViewerResource;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const focused = useIsFocused();
  const { themeVariables } = useAppearancePreferences();
  const [foreground, setForeground] = useState(AppState.currentState !== "background");
  const [selected, setSelected] = useState(resource);
  const [tabs, setTabs] = useState([resource]);
  // The stream reports no page URL, so the bar shows what was last sent to each tab.
  const [addresses, setAddresses] = useState<Readonly<Record<string, string>>>({});
  const [canControl, setCanControl] = useState(false);
  const [streaming, setStreaming] = useState(false);
  const [pictureInPicture, setPictureInPicture] = useState(NO_PICTURE_IN_PICTURE);
  const streamRef = useRef<PreviewStreamRef>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Subscribe to native foreground changes while the preview is mounted.
  useEffect(() => {
    const subscription = AppState.addEventListener("change", (state) =>
      setForeground(state !== "background"),
    );
    return () => subscription.remove();
  }, []);
  const ready = streaming && canControl;
  const command: PreviewStreamRef["command"] = (input) => streamRef.current?.command(input);
  return (
    // The route hides the native header, so the browser bar keeps the controls in the safe area.
    <SafeAreaView
      edges={["left", "right"]}
      style={{ flex: 1, backgroundColor: themeVariables["--color-sheet-solid"] }}
    >
      <BrowserChrome
        scrollsUnderBar={false}
        bar={{
          url: addresses[selected.tabId] ?? "",
          editable: ready,
          canGoBack: ready,
          onClose,
          onBack: () => command({ type: "history", delta: -1 }),
          onReload: () => command({ type: "reload" }),
          onSubmit: (value) => {
            const url = normalizedOrNull(value);
            if (url === null)
              Dialog.alert(gt`Could not open this address`, gt`Enter an http or https URL.`);
            else {
              command({ type: "navigate", url });
              setAddresses((current) => ({ ...current, [selected.tabId]: url }));
            }
          },
          trailing: (
            <>
              {Platform.OS === "ios" && pictureInPicture.supported ? (
                <ControlPill
                  icon={{
                    ios: pictureInPicture.active ? "pip.exit" : "pip.enter",
                    android: "visibility",
                  }}
                  accessibilityLabel={
                    pictureInPicture.active ? gt`Exit picture in picture` : gt`Picture in picture`
                  }
                  onPress={() => streamRef.current?.togglePictureInPicture()}
                />
              ) : null}
              {tabs.length > 1 ? (
                <Menu
                  accessible
                  accessibilityLabel={gt({ context: "browser tabs menu" })`Tabs`}
                  accessibilityRole="button"
                  actions={tabs.map((tab, index) => ({
                    id: tab.tabId,
                    title: gt`Browser ${{ number: String(index + 1) }}`,
                    state: tab.tabId === selected.tabId ? "on" : "off",
                  }))}
                  onPressAction={({ nativeEvent }) => {
                    const tab = tabs.find((entry) => entry.tabId === nativeEvent.event);
                    if (tab === undefined) return;
                    setSelected(tab);
                    setPictureInPicture(NO_PICTURE_IN_PICTURE);
                  }}
                >
                  <ControlPill
                    icon="square.on.square"
                    accessibilityLabel={gt({ context: "browser tabs menu" })`Tabs`}
                  />
                </Menu>
              ) : null}
            </>
          ),
        }}
      >
        {() => (
          <PreviewStreamWebView
            key={`${selected.environmentId}:${selected.threadId}:${selected.tabId}:${selected.serverEpoch}`}
            environmentId={environmentId}
            resource={selected}
            threadId={selected.threadId}
            tabId={selected.tabId}
            paused={!(focused || pictureInPicture.active)}
            backgrounded={!(foreground || pictureInPicture.active)}
            ref={streamRef}
            interactive
            background={themeVariables["--color-sheet-solid"]}
            onPictureInPicture={(state, detail) => {
              setPictureInPicture(state);
              if (detail) Dialog.alert(gt`Picture in picture is unavailable`, detail);
            }}
            onStreamingChange={setStreaming}
            onControl={(control) => setCanControl(control?.controller === "you")}
            onPopup={(popup) => {
              setTabs((current) =>
                current.some((tab) => tab.tabId === popup.tabId) ? current : [...current, popup],
              );
              setSelected(popup);
              setPictureInPicture(NO_PICTURE_IN_PICTURE);
            }}
          />
        )}
      </BrowserChrome>
    </SafeAreaView>
  );
}

function BrowserUnavailableScreen({ onClose }: { readonly onClose: () => void }) {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const contentTopInset = useContentTopInset();
  return (
    <View
      className="flex-1 bg-sheet"
      style={{ paddingTop: contentTopInset, paddingBottom: insets.bottom }}
    >
      <SheetHeader
        title={gt({ context: "screen title" })`Browser`}
        onClose={onClose}
        accessibilityLabel={gt`Close browser`}
      />
    </View>
  );
}

function BrowserPreviewScreen({
  environmentId,
  threadId,
  initialTabId,
  onClose,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly initialTabId: string | null;
  readonly onClose: () => void;
}) {
  const gt = useGT();
  const resolveMessage = useMessages();
  const { themeVariables } = useAppearancePreferences();
  const prepared = usePreparedConnection(environmentId);
  const httpBaseUrl = Option.isSome(prepared) ? prepared.value.httpBaseUrl : null;
  const focused = useIsFocused();
  const foreground = useAppForeground();
  const [selectedTabId, setSelectedTabId] = useState(initialTabId);
  const [pictureInPicture, setPictureInPicture] = useState(NO_PICTURE_IN_PICTURE);
  const [streaming, setStreaming] = useState(false);
  const [canControl, setCanControl] = useState(false);
  const streamRef = useRef<PreviewStreamRef>(null);
  const { tabs, loaded } = useThreadServerBrowserTabs({ environmentId, threadId, enabled: true });
  const tab = tabs.find((entry) => entry.tabId === selectedTabId) ?? latestBrowserTab(tabs);
  const pdfUri =
    tab?.navStatus._tag === "Success" ? previewPdfAssetUrl(tab.navStatus.url, httpBaseUrl) : null;
  const tabId = tab?.tabId ?? null;
  if (tabId !== null && tabId !== selectedTabId) {
    setPictureInPicture(NO_PICTURE_IN_PICTURE);
    setSelectedTabId(tabId);
  }
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- closes the focused route through the navigator once the thread has no browser tabs left
  useEffect(() => {
    if (focused && loaded && tabs.length === 0) onClose();
  }, [focused, loaded, tabs.length, onClose]);
  const onPictureInPicture = (state: PreviewPictureInPictureState, detail?: string) => {
    setPictureInPicture({ supported: state.supported, active: state.active });
    if (detail) Dialog.alert(resolveMessage(msg("Picture in picture is unavailable")), detail);
  };
  const selectTab = (next: string) => {
    setPictureInPicture(NO_PICTURE_IN_PICTURE);
    setSelectedTabId(next);
  };
  const live = (focused && foreground) || pictureInPicture.active;

  const ready = streaming && canControl;
  const command: PreviewStreamRef["command"] = (input) => streamRef.current?.command(input);
  const showPictureInPicture =
    // Android WebView cannot play video in picture in picture.
    Platform.OS === "ios" &&
    pictureInPicture.supported &&
    (pictureInPicture.active || pdfUri === null);

  return (
    // The route spans the Duo's rail, so the screen insets its own sides.
    <SafeAreaView
      edges={["left", "right"]}
      style={{ flex: 1, backgroundColor: themeVariables["--color-sheet-solid"] }}
    >
      <BrowserChrome
        key={tab ? `address:${tab.tabId}` : "address"}
        scrollsUnderBar={false}
        bar={{
          url: tab ? browserTabUrl(tab) : "",
          editable: ready,
          canGoBack: ready && (tab?.canGoBack ?? false),
          onClose,
          onBack: () => command({ type: "history", delta: -1 }),
          onReload: () => command({ type: "reload" }),
          onSubmit: (value) => {
            const url = normalizedOrNull(value);
            if (url === null)
              Dialog.alert(
                resolveMessage(msg("Could not open this address")),
                resolveMessage(msg("Enter an http or https URL.")),
              );
            else command({ type: "navigate", url });
          },
          trailing: (
            <>
              {showPictureInPicture ? (
                <ControlPill
                  icon={{
                    ios: pictureInPicture.active ? "pip.exit" : "pip.enter",
                    android: "visibility",
                  }}
                  accessibilityLabel={
                    pictureInPicture.active ? gt`Exit picture in picture` : gt`Picture in picture`
                  }
                  onPress={() => streamRef.current?.togglePictureInPicture()}
                />
              ) : null}
              {tabs.length > 1 ? (
                <Menu
                  accessible
                  accessibilityLabel={gt({ context: "browser tabs menu" })`Tabs`}
                  accessibilityRole="button"
                  actions={tabs.map((entry) => ({
                    id: entry.tabId,
                    title: browserTabTitle(entry, resolveMessage),
                    subtitle: browserTabUrl(entry),
                    state: entry.tabId === tabId ? "on" : "off",
                  }))}
                  onPressAction={({ nativeEvent }) => selectTab(nativeEvent.event)}
                >
                  <ControlPill
                    icon="square.on.square"
                    accessibilityLabel={gt({ context: "browser tabs menu" })`Tabs`}
                  />
                </Menu>
              ) : null}
              {tab ? (
                <BrowserTabMenu
                  environmentId={environmentId}
                  tab={tab}
                  streaming={streaming}
                  onPaste={ready ? () => streamRef.current?.paste() : undefined}
                  onReleaseControl={ready ? () => command({ type: "releaseControl" }) : undefined}
                />
              ) : null}
            </>
          ),
        }}
      >
        {({ onScrollDirection }) =>
          tab ? (
            live ? (
              <View className="flex-1">
                <SiteHoldBanner environmentId={environmentId} tab={tab} />
                <PreviewStreamWebView
                  key={`stream:${tab.tabId}`}
                  environmentId={environmentId}
                  threadId={threadId}
                  tabId={tab.tabId}
                  pdfUri={pdfUri}
                  ref={streamRef}
                  interactive
                  background={themeVariables["--color-sheet-solid"]}
                  onPictureInPicture={onPictureInPicture}
                  onStreamingChange={setStreaming}
                  onScrollDirection={onScrollDirection}
                  onControl={(control) => setCanControl(control?.controller === "you")}
                />
              </View>
            ) : (
              <View className="flex-1" />
            )
          ) : (
            <View className="flex-1 items-center justify-center">
              {focused && foreground ? (
                <AppActivityIndicator color={themeVariables["--color-icon"]} />
              ) : null}
            </View>
          )
        }
      </BrowserChrome>
    </SafeAreaView>
  );
}

function normalizedOrNull(value: string): string | null {
  try {
    return normalizePreviewUrl(value);
  } catch {
    return null;
  }
}
