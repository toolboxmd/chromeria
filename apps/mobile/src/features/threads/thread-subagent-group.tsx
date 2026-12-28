import { connectedEnvironmentIdsAtom } from "../../state/presentation";
import { resolveSubagentOpen } from "@t3tools/client-runtime/state/remote-tasks";
import { RemoteTaskViewer } from "./RemoteTaskViewer";
import { useAtomValue } from "@effect/atom-react";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import * as DateTime from "effect/DateTime";
import { part, plural, useGT, useMessages } from "gt-react-native";
import { Pressable } from "react-native";
import { useState } from "react";
import { StackActions, useNavigation } from "@react-navigation/native";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  isActiveSubagentStatus,
  subagentLatestResult,
} from "@t3tools/client-runtime/state/subagentRuntime";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { AppText as Text } from "../../components/ui/AppText";
import type { ThreadFeedEntry } from "@t3tools/client-runtime/work-log/thread-feed";
import { environmentThreadDetails } from "../../state/threads";
import { useThreadShell } from "../../state/entities";
import { subagentCardElapsed } from "./subagent-card-presentation";
import { SubagentProviderMark, useSubagentProvider } from "./SubagentRow";
import { SubagentStatusDot } from "./SubagentStatusDot";
import { resolveSubagentRowPresentation } from "./threadAgentsPresentation";
import { useVisibleElapsedClock } from "./use-visible-second-clock";
import { subagentChildTarget } from "@t3tools/client-runtime/state/thread-relationships";
import { WorkLogBlock, WorkLogIconSlot, WorkLogPressable } from "./work-log-layout";

import { useOpenThreadInspector } from "./thread-inspector-navigation";
import { useOpenLinkedThreadRead } from "./useOpenLinkedThread";

type SubagentItem = Extract<OrchestrationV2TurnItem, { type: "subagent" }>;
function AgentMark({ environmentId, item }: { environmentId: EnvironmentId; item: SubagentItem }) {
  return <SubagentProviderMark provider={useSubagentProvider(environmentId, item)} size={16} />;
}

function AgentElapsed({
  environmentId,
  agent,
}: {
  environmentId: EnvironmentId;
  agent: SubagentItem;
}) {
  const nowMs = useVisibleElapsedClock(
    environmentId,
    isActiveSubagentStatus(agent.status) && agent.startedAt
      ? DateTime.toEpochMillis(agent.startedAt)
      : null,
  );
  const elapsed = subagentCardElapsed([agent], nowMs, useMessages(), useFormattingLocale());
  return elapsed ? (
    <Text className="text-xs tabular-nums text-foreground-muted">{elapsed}</Text>
  ) : null;
}

// Fork: the child thread's own shell says when it awaits approval or input, here or remotely.
function AgentRowStatus({
  agent,
  environmentId,
}: {
  agent: SubagentItem & Pick<OrchestrationV2Subagent, "childThreadId" | "remoteChild">;
  environmentId: EnvironmentId;
}) {
  const messages = useMessages();
  const childTarget = subagentChildTarget(agent);
  const child = useThreadShell(
    childTarget === null
      ? null
      : scopeThreadRef(childTarget.environmentId ?? environmentId, childTarget.threadId),
  )?.source;
  const presentation = resolveSubagentRowPresentation(agent, false, child, messages);
  return (
    <>
      <Text numberOfLines={1} className="min-w-0 flex-1 font-t3-medium text-sm text-foreground">
        {presentation.title}
      </Text>
      <AgentElapsed environmentId={environmentId} agent={agent} />
      <Text className="text-xs text-foreground-muted">{presentation.statusLabel}</Text>
      <SubagentStatusDot tone={presentation.tone} placement="sheet" />
    </>
  );
}

export function ThreadSubagentGroup(props: {
  readonly entry: Extract<ThreadFeedEntry, { type: "activity-group" }>;
  readonly onToggle: (groupId: string, anchorKey: string) => void;
  readonly environmentId: EnvironmentId;
}) {
  const gt = useGT();
  const [remoteTaskId, setRemoteTaskId] = useState<string | null>(null);
  const navigation = useNavigation();
  const openInspector = useOpenThreadInspector();
  const openLinkedRead = useOpenLinkedThreadRead();
  const { agentToggle: toggle, activities } = props.entry;
  const members = activities.flatMap(({ projectedItem }) =>
    projectedItem.item.type === "subagent" ? [projectedItem.item] : [],
  );
  const liveAgents = useAtomValue(
    environmentThreadDetails.threadOutlineAtom(
      scopeThreadRef(props.environmentId, members[0]!.threadId),
    ),
    (thread) => thread?.projection.subagents,
  );
  const agents = members.map((item) => {
    const live = liveAgents?.find((agent) => agent.id === item.subagentId);
    return {
      ...item,
      status: live?.status ?? item.status,
      startedAt: live?.startedAt ?? item.startedAt,
      completedAt: live?.completedAt ?? item.completedAt,
      result: (live === undefined ? undefined : subagentLatestResult(live)) ?? item.result,
      progress: live?.progress ?? item.progress,
      // A remote launch attaches its thread on the live record after the
      // turn item was first projected.
      childThreadId: live?.childThreadId ?? item.childThreadId,
      remoteChild: live?.remoteChild ?? item.remoteChild,
    };
  });
  const selectedRemote = agents.find((agent) => agent.subagentId === remoteTaskId);
  const connectedEnvironmentIds = useAtomValue(connectedEnvironmentIdsAtom);
  return (
    <WorkLogBlock continues={props.entry.continuesWorkLog}>
      {selectedRemote ? (
        <RemoteTaskViewer
          environmentId={props.environmentId}
          task={{
            id: selectedRemote.subagentId,
            threadId: selectedRemote.threadId,
            title: selectedRemote.title,
            result: selectedRemote.result,
            remoteChild: selectedRemote.remoteChild,
          }}
          onClose={() => setRemoteTaskId(null)}
        />
      ) : null}
      {agents.map((agent) => {
        // A task in a linked environment opens there, if this app is connected to it.
        const route = resolveSubagentOpen(
          subagentChildTarget(agent),
          agent.remoteChild,
          props.environmentId,
          (id) => connectedEnvironmentIds.includes(id),
        );
        return (
          <WorkLogPressable
            key={agent.id}
            accessible
            accessibilityRole={route === null ? undefined : "link"}
            accessibilityHint={
              route?.kind === "source"
                ? gt`Runs on ${{ label: agent.remoteChild?.label }}, available through this conversation`
                : route === null
                  ? agent.remoteChild
                    ? gt`Running on ${{ label: agent.remoteChild.label }}. Its thread opens once the launch there is attached`
                    : gt`Provider-managed agent`
                  : route.kind === "direct"
                    ? gt`Opens this agent's thread`
                    : gt`Opens a read-only view of this agent's thread on ${{ label: route.target.label }}`
            }
            disabled={route === null}
            onPress={() => {
              if (route?.kind === "source") {
                setRemoteTaskId(agent.subagentId);
                return;
              }
              if (route === null) return;
              if (route.kind === "linked") {
                openLinkedRead(route.target, route.target, agent.title, {
                  source: {
                    environmentId: props.environmentId,
                    threadId: members[0]!.threadId,
                  },
                });
                return;
              }
              const threadId = route.target.threadId;
              const environmentId = route.target.environmentId ?? props.environmentId;
              if (
                openInspector(
                  { environmentId: props.environmentId, threadId: members[0]!.threadId },
                  {
                    type: "thread",
                    environmentId,
                    threadId,
                  },
                )
              )
                return;
              navigation.dispatch(
                StackActions.push("Thread", {
                  environmentId: String(environmentId),
                  threadId: String(threadId),
                }),
              );
            }}
          >
            <WorkLogIconSlot>
              <AgentMark item={agent} environmentId={props.environmentId} />
            </WorkLogIconSlot>
            <AgentRowStatus agent={agent} environmentId={props.environmentId} />
          </WorkLogPressable>
        );
      })}
      {toggle ? (
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded: toggle.expanded }}
          accessibilityValue={{ text: toggle.summary }}
          onPress={() => props.onToggle(toggle.groupId, props.entry.id)}
          className="min-h-[44px] justify-center pl-8 active:opacity-70"
        >
          <Text className="text-sm text-foreground-muted">
            {toggle.expanded
              ? gt`Show less`
              : gt`${plural({ count: toggle.count }, { one: part`Show ${{ count: toggle.count }} more`, other: part`Show ${{ count: toggle.count }} more` })}`}
          </Text>
        </Pressable>
      ) : null}
    </WorkLogBlock>
  );
}
