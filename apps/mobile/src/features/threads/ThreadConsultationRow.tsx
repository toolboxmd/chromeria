import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  type ConsultationLineState,
  consultationLine,
} from "@t3tools/client-runtime/state/consultation";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { part, plural, T, useGT, Var } from "gt-react-native";
import { View } from "react-native";

import { type AppSymbolName, SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { useQuietThreadShell } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { useOpenLinkedThread } from "./useOpenLinkedThread";
import { WorkLogIconSlot, WorkLogLabel, WorkLogPressable } from "./work-log-layout";

const STATE_ICONS: Record<ConsultationLineState, readonly [AppSymbolName, string]> = {
  talking: ["bubble.left.and.bubble.right", "accent-icon-muted"],
  asked: ["checkmark", "accent-adaptive-emerald-600-400"],
  failed: ["xmark", "accent-danger-foreground"],
  stopped: ["stop.fill", "accent-icon-muted"],
  unknown: ["bubble.left.and.bubble.right", "accent-icon-muted"],
};

/** Fork: one consultation in the asking chat. It reads its side chat itself, so only it follows. */
export function ThreadConsultationRow(props: {
  readonly environmentId: EnvironmentId;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }>;
  readonly copied: boolean;
  readonly onCopy: () => void;
}) {
  const { item } = props;
  const gt = useGT();
  const openLinkedThread = useOpenLinkedThread();
  const sideChat = useQuietThreadShell(scopeThreadRef(props.environmentId, item.targetThreadId));
  // Shells leave out archived threads too, so only the server's answer says one is deleted.
  const titles = useEnvironmentQuery(
    sideChat === null
      ? orchestrationEnvironment.threadTitles({
          environmentId: props.environmentId,
          input: { threadIds: [item.targetThreadId] },
        })
      : null,
  ).data;
  const deleted = titles !== null && !Object.hasOwn(titles, item.targetThreadId);
  const line = consultationLine(item, sideChat?.source ?? null, deleted);
  if (line === null) return null;

  const title = line.consultedTitle?.trim() || gt`Untitled thread`;
  const [icon, tintColorClassName] = STATE_ICONS[line.state];
  return (
    <WorkLogPressable
      accessibilityRole={line.canOpen ? "button" : "text"}
      accessibilityHint={gt`Long press to copy.`}
      onPress={
        line.canOpen
          ? () =>
              openLinkedThread({ environmentId: props.environmentId, threadId: line.sideChatId })
          : undefined
      }
      onLongPress={props.onCopy}
    >
      <WorkLogIconSlot>
        <SymbolView
          name={icon}
          size={14}
          weight="medium"
          tintColorClassName={tintColorClassName}
          type="monochrome"
        />
      </WorkLogIconSlot>
      <WorkLogLabel>
        <ConsultationText state={line.state} title={title} />
      </WorkLogLabel>
      {props.copied ? (
        <Text className="font-t3-medium text-3xs text-adaptive-emerald-600-400">
          <T>Copied</T>
        </Text>
      ) : null}
      {line.messageCount === null || line.messageCount === 0 ? null : (
        <Text className="shrink-0 text-xs tabular-nums text-foreground-muted">
          {gt`${plural(
            { count: line.messageCount },
            {
              one: part`${{ count: line.messageCount }} message`,
              other: part`${{ count: line.messageCount }} messages`,
            },
          )}`}
        </Text>
      )}
      {line.canOpen ? (
        <View className="h-4 w-4 items-center justify-center">
          <SymbolView name="chevron.right" size={11} tintColorClassName="accent-icon-muted" />
        </View>
      ) : null}
    </WorkLogPressable>
  );
}

function ConsultationText(props: {
  readonly state: ConsultationLineState;
  readonly title: string;
}) {
  const title = <Text className="font-t3-bold text-foreground">{props.title}</Text>;
  switch (props.state) {
    case "talking":
      return (
        <T>
          Consulting <Var>{title}</Var>
        </T>
      );
    case "asked":
      return (
        <T>
          Asked <Var>{title}</Var>
        </T>
      );
    case "failed":
      return (
        <T>
          Consultation with <Var>{title}</Var> failed
        </T>
      );
    case "stopped":
      return (
        <T>
          Consultation with <Var>{title}</Var> stopped
        </T>
      );
    case "unknown":
      return (
        <T>
          Consulted <Var>{title}</Var>
        </T>
      );
  }
}
