import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  agreementLine,
  type ConsultationLineState,
  consultationLine,
} from "@t3tools/client-runtime/state/consultation";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { part, plural, T, useGT, Var } from "gt-react-native";
import type { ReactNode } from "react";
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
  agreed: ["checkmark", "accent-adaptive-emerald-600-400"],
  cancelled: ["slash.circle", "accent-icon-muted"],
};

function useSideChat(environmentId: EnvironmentId, sideChatId: ThreadId | null) {
  const sideChat = useQuietThreadShell(
    sideChatId === null ? null : scopeThreadRef(environmentId, sideChatId),
  );
  // Shells leave out archived threads too, so only the server's answer says one is deleted.
  const titles = useEnvironmentQuery(
    sideChatId !== null && sideChat === null
      ? orchestrationEnvironment.threadTitles({
          environmentId,
          input: { threadIds: [sideChatId] },
        })
      : null,
  ).data;
  return {
    sideChat: sideChat?.source ?? null,
    deleted: sideChatId !== null && titles !== null && !Object.hasOwn(titles, sideChatId),
  };
}

/** The one line of a consultation in either chat. A null `openId` leads nowhere. */
export function SideChatLine(props: {
  readonly environmentId: EnvironmentId;
  readonly state: ConsultationLineState;
  readonly title: string;
  readonly trailing?: ReactNode;
  readonly openId: ThreadId | null;
  readonly onCopy?: () => void;
}) {
  const { environmentId, openId } = props;
  const gt = useGT();
  const openLinkedThread = useOpenLinkedThread();
  const [icon, tintColorClassName] = STATE_ICONS[props.state];
  return (
    <WorkLogPressable
      accessibilityRole={openId === null ? "text" : "button"}
      accessibilityHint={props.onCopy ? gt`Long press to copy.` : undefined}
      onPress={
        openId === null ? undefined : () => openLinkedThread({ environmentId, threadId: openId })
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
        <ConsultationText state={props.state} title={props.title.trim() || gt`Untitled thread`} />
      </WorkLogLabel>
      {props.trailing}
      {openId === null ? null : (
        <View className="h-4 w-4 items-center justify-center">
          <SymbolView name="chevron.right" size={11} tintColorClassName="accent-icon-muted" />
        </View>
      )}
    </WorkLogPressable>
  );
}

/** Fork: one consultation in the asking chat. It reads its side chat itself, so only it follows. */
export function ThreadConsultationRow(props: {
  readonly environmentId: EnvironmentId;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }>;
  readonly copied: boolean;
  readonly onCopy: () => void;
}) {
  const { item } = props;
  const gt = useGT();
  const { sideChat, deleted } = useSideChat(props.environmentId, item.targetThreadId);
  const line = consultationLine(item, sideChat, deleted);
  if (line === null) return null;
  return (
    <SideChatLine
      environmentId={props.environmentId}
      state={line.state}
      title={line.consultedTitle ?? ""}
      openId={line.canOpen ? line.sideChatId : null}
      onCopy={props.onCopy}
      trailing={
        <>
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
        </>
      }
    />
  );
}

/** Fork: the agreement in the consulted chat (toolboxmd/chromeria#1602); its outcome goes below. */
export function ThreadAgreementRow(props: {
  readonly environmentId: EnvironmentId;
  readonly message: Pick<OrchestrationV2ConversationMessage, "text"> &
    Partial<Pick<OrchestrationV2ConversationMessage, "context" | "senderThreadId">>;
}) {
  const { message } = props;
  const { sideChat, deleted } = useSideChat(
    props.environmentId,
    message.context?.agreement?.consultationThreadId ?? null,
  );
  const line = agreementLine(message, sideChat, deleted);
  if (line === null) return null;
  return (
    <SideChatLine
      environmentId={props.environmentId}
      state="agreed"
      title={line.askingTitle}
      openId={line.canOpen ? line.sideChatId : null}
    />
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
          Failed to consult <Var>{title}</Var>
        </T>
      );
    case "stopped":
      return (
        <T>
          Stopped consulting <Var>{title}</Var>
        </T>
      );
    case "unknown":
      return (
        <T>
          Consulted <Var>{title}</Var>
        </T>
      );
    case "agreed":
      return (
        <T>
          Agreed with <Var>{title}</Var>
        </T>
      );
    case "cancelled":
      return <T>Agreement cancelled</T>;
  }
}
