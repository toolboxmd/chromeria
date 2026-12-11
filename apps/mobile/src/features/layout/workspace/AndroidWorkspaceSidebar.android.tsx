import { AndroidPromachosTab } from "../../promachos/PromachosTabScreen";
import { useAndroidFloatingTabs } from "../../settings/appearance/AppearancePreferencesProvider";
import { WorkspaceNoTabs } from "./WorkspaceNoTabs";
import { useEnabledNavigationTabs } from "./navigation-tabs";
import { NAVIGATION_TAB_ORDER } from "./navigation-tab-order";
import { workspaceUsesColumns } from "./workspace-tabs-state";
import { useNavigationState } from "@react-navigation/native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { useAndroidControlSizing } from "../../../components/ui/useAndroidControlSizing";
import { FLOATING_TABS } from "./floating-workspace-tabs";
import { View } from "react-native";
import { ScreenContent } from "../../../components/ui/ScreenContent";
import { AppBar } from "../../../components/ui/AppBar";
import { useGT } from "gt-react-native";
import { PullRequestsScreen } from "../../pull-requests/PullRequestsScreen";
import { ListSearchToolbar } from "./ListSearchToolbar.android";
import { IssuesScreen } from "../../issues/IssuesScreen";
import { selectedIssueKey } from "../../issues/issueParams";
import { selectedPullRequestKey } from "../../pull-requests/pullRequestSelection";
import { AndroidHomeFabLayout } from "../../home/AndroidHomeFab";
import { useAdaptiveWorkspaceLayout } from "../adaptive-workspace-context";
import { useAndroidWorkspaceRoot } from "./AndroidWorkspaceTabsProvider";
import {
  WorkspaceTabsContext,
  useWorkspaceTabControls,
  useWorkspaceTabsSelector,
} from "./WorkspaceTabsContext";
import { WorkspaceTabPanes } from "./WorkspaceTabPanes";
import { WorkspaceThreadSidebar } from "./WorkspaceThreadSidebar";
import { WorkspaceAppBarScope } from "../../../components/ui/WorkspaceAppBar.android";

/** The Home route in the sidebar column: the selected tab's list. */
export function AndroidWorkspaceSidebar() {
  const gt = useGT();
  const floatingTabsEnabled = useAndroidFloatingTabs();
  const controls = useWorkspaceTabControls()!;
  const selectedTab = useWorkspaceTabsSelector((state) => state.selectedTab)!;
  const enabled = useEnabledNavigationTabs();
  const insets = useSafeAreaInsets();
  const { fabSize } = useAndroidControlSizing();
  const { revealPrimarySidebar, startNewTask } = useAdaptiveWorkspaceLayout();
  const selectedPullRequest = useNavigationState(selectedPullRequestKey);
  const selectedIssue = useNavigationState(selectedIssueKey);
  // Settings and the one-page tabs cover the sidebar.
  const coveredByPage =
    (useAndroidWorkspaceRoot()?.settingsOpen ?? false) || !workspaceUsesColumns(selectedTab);
  const bottomClearance = floatingTabsEnabled
    ? insets.bottom + FLOATING_TABS.bottom + FLOATING_TABS.edge + fabSize
    : 16;
  const context = { ...controls, bottomClearance };
  if (enabled.length === 0) return <WorkspaceNoTabs />;
  return (
    <AndroidHomeFabLayout sidebar disabled={coveredByPage} onStartNewTask={startNewTask}>
      <WorkspaceAppBarScope>
        <WorkspaceTabPanes
          tabs={NAVIGATION_TAB_ORDER}
          selected={selectedTab}
          renderTab={(tab) =>
            tab === "threads" ? (
              <WorkspaceThreadSidebar />
            ) : tab === "usage" || tab === "workflows" ? (
              <View className="flex-1 bg-screen" />
            ) : tab === "promachos" ? (
              <WorkspaceTabsContext value={context}>
                <View className="flex-1 bg-header">
                  <AppBar embedded title={gt`Promachos`} />
                  <ScreenContent insetHorizontal>
                    <AndroidPromachosTab />
                  </ScreenContent>
                </View>
              </WorkspaceTabsContext>
            ) : tab === "issues" ? (
              <WorkspaceTabsContext value={context}>
                <IssuesScreen
                  sidebar
                  selectedIssueKey={selectedIssue}
                  renderFrame={(filters, list) => (
                    <View className="flex-1 bg-header">
                      <ListSearchToolbar
                        tab="issues"
                        filters={filters}
                        onRequestVisibility={revealPrimarySidebar}
                      />
                      <ScreenContent insetHorizontal>{list}</ScreenContent>
                    </View>
                  )}
                />
              </WorkspaceTabsContext>
            ) : (
              <WorkspaceTabsContext value={context}>
                <PullRequestsScreen
                  sidebar
                  selectedPullRequestKey={selectedPullRequest}
                  renderFrame={(filters, list) => (
                    <View className="flex-1 bg-header">
                      <ListSearchToolbar
                        tab="pullRequests"
                        filters={filters}
                        onRequestVisibility={revealPrimarySidebar}
                      />
                      <ScreenContent insetHorizontal>{list}</ScreenContent>
                    </View>
                  )}
                />
              </WorkspaceTabsContext>
            )
          }
        />
      </WorkspaceAppBarScope>
    </AndroidHomeFabLayout>
  );
}
