import { useAtomValue } from "@effect/atom-react";
import { StackActions, useNavigation, type StaticScreenProps } from "@react-navigation/native";
import { useState, type ComponentProps } from "react";
import {
  findBackgroundSubagentItem,
  resolveSubagentOpen,
} from "@t3tools/client-runtime/state/remote-tasks";
import { subagentChildTarget } from "@t3tools/client-runtime/state/thread-relationships";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  presentPendingBackgroundWork,
  type PendingBackgroundWorkItem,
} from "@t3tools/client-runtime/state/thread-execution";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Haptics from "expo-haptics";
import { msg, T, useGT, useMessages } from "gt-react-native";
import { Pressable, ScrollView, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { SheetHeader } from "../../components/ui/SheetHeader";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { ScreenContent } from "../../components/ui/ScreenContent";
import { useEnvironments } from "../../state/environments";
import { useLinkedEnvironments } from "../../state/peerLinks";
import { environmentThreadDetails, environmentThreadShells } from "../../state/threads";
import { backgroundWorkLinkTargets, backgroundWorkThreadTarget } from "./backgroundWorkTarget";
import { RemoteTaskViewer } from "./RemoteTaskViewer";
import type { SubagentThreadTarget } from "./threadAgentsPresentation";
import { useOpenLinkedThreadRead } from "./useOpenLinkedThread";
import { promachosJobItems, promachosJobs } from "@t3tools/client-runtime/promachos/jobs";
import { usePromachosChatModels } from "../promachos/promachosHome";
import { usePromachosThreadStructure } from "../promachos/promachosThread";

const KIND_LABELS = {
  subagent: msg("Subagent"),
  command: msg({ context: "noun, a running shell command" })`Command`,
  monitor: msg({ context: "noun, a background watcher task" })`Monitor`,
  background_task: msg("Background task"),
} as const;

type BackgroundWorkTarget = { readonly environmentId: EnvironmentId; readonly threadId: ThreadId };

export function ThreadBackgroundWorkSheet({ route }: StaticScreenProps<BackgroundWorkTarget>) {
  const navigation = useNavigation();
  const insets = useSafeAreaInsets();
  const gt = useGT();
  const m = useMessages();
  const target = route.params;
  const parentRef = scopeThreadRef(target.environmentId, target.threadId);
  const thread = useAtomValue(environmentThreadShells.threadShellAtom(parentRef));
  const projection = useAtomValue(
    environmentThreadDetails.threadAtom(parentRef),
    (detail) => detail?.projection,
  );
  const [selectedTask, setSelectedTask] = useState<
    ComponentProps<typeof RemoteTaskViewer>["task"] | null
  >(null);
  const viewingTask =
    projection?.subagents.find((agent) => agent.id === selectedTask?.id) ?? selectedTask;
  const presentation = presentPendingBackgroundWork(thread?.pendingBackgroundTasks ?? [], m);
  // Fork (promachos-mode): a Promachos chat lists its live line's jobs, which count work a live
  // run still holds, instead of the settled-only list.
  const promachos =
    usePromachosChatModels(
      thread ? { environmentId: target.environmentId, projectId: thread.projectId } : null,
    ) !== null;
  const promachosThread = usePromachosThreadStructure(parentRef, promachos);
  const items =
    promachosThread === null
      ? (presentation?.items ?? [])
      : promachosJobItems(promachosJobs(promachosThread, m), promachosThread.subagents, m);
  const openLinkedRead = useOpenLinkedThreadRead();
  const { presentationById } = useEnvironments();
  const ownConnection = (environmentId: EnvironmentId) => {
    const own = presentationById.get(environmentId);
    return own && { connected: own.connection.phase === "connected" };
  };
  const remote = backgroundWorkLinkTargets(items, ownConnection);
  const links = useLinkedEnvironments(remote.length > 0 ? target.environmentId : null, remote);
  const openThread = (child: SubagentThreadTarget, title: string) => {
    void Haptics.selectionAsync();
    if (child.linked !== undefined) {
      openLinkedRead(child, child.linked, title, { source: target, replace: true });
      return;
    }
    // A thread replaces the leaf sheet so workspace back navigation still works.
    navigation.dispatch(
      StackActions.replace("Thread", {
        environmentId: child.environmentId,
        threadId: child.threadId,
      }),
    );
  };
  const content = (
    <ScrollView
      nestedScrollEnabled
      className="flex-1"
      contentInsetAdjustmentBehavior="automatic"
      contentContainerClassName="px-5 pb-6"
      contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 16) + 8 }}
    >
      {items.length === 0 ? (
        <Text className="pt-6 text-center text-sm text-foreground-muted">
          <T>Nothing running in the background.</T>
        </Text>
      ) : (
        items.map((item) => {
          const turnItem =
            item.kind === "subagent" && projection !== undefined
              ? findBackgroundSubagentItem(projection.turnItems, item.taskId)
              : undefined;
          const taskId = turnItem?.subagentId ?? item.taskId;
          const agent =
            item.kind === "subagent"
              ? projection?.subagents.find((candidate) => candidate.id === taskId)
              : undefined;
          const subagent =
            agent ??
            (turnItem === undefined ? undefined : { ...turnItem, id: turnItem.subagentId });
          const route =
            subagent === undefined
              ? null
              : resolveSubagentOpen(
                  subagentChildTarget(subagent),
                  subagent.remoteChild,
                  target.environmentId,
                  (id) => ownConnection(id)?.connected === true,
                );
          const child =
            route?.kind === "direct"
              ? {
                  threadId: route.target.threadId,
                  environmentId: route.target.environmentId ?? target.environmentId,
                }
              : route?.kind === "linked"
                ? { ...route.target, linked: route.target }
                : subagent === undefined
                  ? backgroundWorkThreadTarget(item, target.environmentId, ownConnection, (id) =>
                      links.get(id),
                    )
                  : null;
          const onOpen =
            route?.kind === "source" && subagent !== undefined
              ? () => setSelectedTask(subagent)
              : child === null
                ? undefined
                : () => openThread(child, item.label);
          return <BackgroundWorkRow key={item.taskId} item={item} onOpen={onOpen} />;
        })
      )}
    </ScrollView>
  );
  return (
    <View collapsable={false} className="flex-1 bg-sheet">
      <SheetHeader title={gt`Background work`} onClose={() => navigation.goBack()} />
      <ScreenContent>{content}</ScreenContent>
      {viewingTask ? (
        <RemoteTaskViewer
          environmentId={target.environmentId}
          task={viewingTask}
          onClose={() => setSelectedTask(null)}
        />
      ) : null}
    </View>
  );
}

function BackgroundWorkRow(props: {
  readonly item: PendingBackgroundWorkItem;
  readonly onOpen: (() => void) | undefined;
}) {
  const { item, onOpen } = props;
  const gt = useGT();
  const m = useMessages();
  const row = (
    <View className="flex-row items-center gap-3 border-b border-border py-3.5">
      <SymbolView
        name={
          item.kind === "subagent" ? "person.2" : item.kind === "monitor" ? "clock" : "terminal"
        }
        size={15}
        tintColorClassName="accent-foreground-muted"
        type="monochrome"
      />
      <View className="min-w-0 flex-1">
        <Text className="font-t3-medium text-sm text-foreground">{item.label}</Text>
        <Text className="text-xs text-foreground-muted">{m(KIND_LABELS[item.kind])}</Text>
      </View>
      {onOpen === undefined ? null : (
        <SymbolView name="chevron.right" size={12} tintColorClassName="accent-icon-subtle" />
      )}
    </View>
  );
  return onOpen === undefined ? (
    <View accessible>{row}</View>
  ) : (
    <Pressable
      accessibilityRole="link"
      accessibilityLabel={gt`Open subagent ${{ label: item.label }}`}
      onPress={onOpen}
      className="active:opacity-70"
    >
      {row}
    </Pressable>
  );
}
