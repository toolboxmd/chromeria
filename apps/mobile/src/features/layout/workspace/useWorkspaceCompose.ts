import { useGT } from "gt-react-native";

import { useAdaptiveWorkspaceLayout } from "../adaptive-workspace-context";
import { usePromachosCompose } from "../../promachos/usePromachosCompose";
import { useWorkspaceTabControls, useWorkspaceTabsSelector } from "./WorkspaceTabsContext";

export function useWorkspaceCompose() {
  const gt = useGT();
  const workspace = useWorkspaceTabControls();
  const { startNewTask } = useAdaptiveWorkspaceLayout();
  // Fork: the Promachos tab starts a conversation in his home, from the same button.
  const promachos = usePromachosCompose();
  const promachosSelected = useWorkspaceTabsSelector((state) => state.selectedTab === "promachos");
  if (!workspace) return null;
  if (!workspace.settingsOpen && promachosSelected === true) return promachos;
  return { label: gt`New chat`, onPress: startNewTask } as const;
}
