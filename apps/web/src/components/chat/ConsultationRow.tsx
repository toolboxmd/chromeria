import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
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
import { part, plural, T, useGT, Var } from "gt-react";
import {
  CheckIcon,
  ChevronRightIcon,
  CircleOffIcon,
  CircleStopIcon,
  type LucideIcon,
  MessagesSquareIcon,
  XIcon,
} from "lucide-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { type ReactNode, use } from "react";

import { SideThreadsOpenContext, useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";
import { cn } from "../../lib/utils";
import { useQuietThreadShell } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuerySelector } from "../../state/query";
import { textDirection } from "../../textDirection";
import { WorkLogButton, WorkLogRow } from "./WorkLog";

const STATE_ICONS: Record<ConsultationLineState, readonly [LucideIcon, string]> = {
  talking: [MessagesSquareIcon, "text-icon-muted"],
  asked: [CheckIcon, "text-success-foreground"],
  failed: [XIcon, "text-destructive-foreground"],
  stopped: [CircleStopIcon, "text-icon-muted"],
  unknown: [MessagesSquareIcon, "text-icon-muted"],
  agreed: [CheckIcon, "text-success-foreground"],
  cancelled: [CircleOffIcon, "text-icon-muted"],
};

const selectTitles = (result: AsyncResult.AsyncResult<Record<ThreadId, string>, unknown>) =>
  AsyncResult.getOrElse(result, () => null);

type OpenThread = (
  threadId: ThreadId,
  environmentId?: EnvironmentId,
  intent?: SideThreadOpenIntent,
) => void;

function useSideChat(environmentId: EnvironmentId, sideChatId: ThreadId | null) {
  // Read-only timelines (guest page, linked pane) have no environment to ask.
  const canOpenThreads = use(SideThreadsOpenContext);
  const watchedId = canOpenThreads ? sideChatId : null;
  const sideChat = useQuietThreadShell(
    watchedId === null ? null : scopeThreadRef(environmentId, watchedId),
  );
  // Shells leave out archived threads too, so only the server's answer says one is deleted.
  const titles = useEnvironmentQuerySelector(
    watchedId !== null && sideChat === null
      ? orchestrationEnvironment.threadTitles({ environmentId, input: { threadIds: [watchedId] } })
      : null,
    selectTitles,
  );
  return {
    canOpenThreads,
    sideChat: sideChat?.source ?? null,
    deleted: watchedId !== null && titles !== null && !Object.hasOwn(titles, watchedId),
  };
}

/** The one line of a consultation in either chat. A null `openId` leads nowhere. */
function SideChatLine(props: {
  readonly itemType: OrchestrationV2TurnItem["type"];
  readonly state: ConsultationLineState;
  readonly title: string;
  readonly trailing?: ReactNode;
  readonly openId: ThreadId | null;
  readonly onOpenThread: OpenThread;
}) {
  const { openId } = props;
  const gt = useGT();
  const trigger = useSideThreadTrigger();
  const [Icon, iconClassName] = STATE_ICONS[props.state];
  const row = {
    "data-v2-item-type": props.itemType,
    icon: <Icon aria-hidden className={cn("size-4 shrink-0", iconClassName)} />,
    label: (
      <ConsultationText state={props.state} title={props.title.trim() || gt`Untitled thread`} />
    ),
  };
  if (openId === null) return <WorkLogRow {...row} trailing={props.trailing} />;
  return (
    <WorkLogButton
      {...row}
      trailing={
        <>
          {props.trailing}
          <ChevronRightIcon
            aria-hidden
            className="size-3.5 shrink-0 text-icon-muted rtl:rotate-180"
          />
        </>
      }
      {...trigger((intent) => props.onOpenThread(openId, undefined, intent))}
    />
  );
}

/** Fork: one consultation in the asking chat. It reads its side chat itself, so only it follows. */
export function ConsultationRow(props: {
  readonly environmentId: EnvironmentId;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }>;
  readonly onOpenThread: OpenThread;
}) {
  const { item } = props;
  const gt = useGT();
  const { canOpenThreads, sideChat, deleted } = useSideChat(
    props.environmentId,
    item.targetThreadId,
  );
  const line = consultationLine(item, sideChat, deleted);
  if (line === null) return null;
  return (
    <SideChatLine
      itemType={item.type}
      state={line.state}
      title={line.consultedTitle ?? ""}
      trailing={
        line.messageCount === null || line.messageCount === 0 ? null : (
          <span className="shrink-0 text-xs text-muted-foreground tabular-nums">
            {gt`${plural(
              { count: line.messageCount },
              {
                one: part`${{ count: line.messageCount }} message`,
                other: part`${{ count: line.messageCount }} messages`,
              },
            )}`}
          </span>
        )
      }
      openId={canOpenThreads && line.canOpen ? line.sideChatId : null}
      onOpenThread={props.onOpenThread}
    />
  );
}

/** Fork: the agreement in the consulted chat (toolboxmd/chromeria#1602); its outcome goes below. */
export function AgreementRow(props: {
  readonly environmentId: EnvironmentId;
  readonly message: Pick<OrchestrationV2ConversationMessage, "text"> &
    Partial<Pick<OrchestrationV2ConversationMessage, "context" | "senderThreadId">>;
  readonly onOpenThread: OpenThread;
}) {
  const { message } = props;
  const { canOpenThreads, sideChat, deleted } = useSideChat(
    props.environmentId,
    message.context?.agreement?.consultationThreadId ?? null,
  );
  const line = agreementLine(message, sideChat, deleted);
  if (line === null) return null;
  return (
    <SideChatLine
      itemType="user_message"
      state="agreed"
      title={line.askingTitle}
      openId={canOpenThreads && line.canOpen ? line.sideChatId : null}
      onOpenThread={props.onOpenThread}
    />
  );
}

function ConsultationText(props: {
  readonly state: ConsultationLineState;
  readonly title: string;
}) {
  const title = (
    <strong className="font-medium text-foreground" dir={textDirection(props.title)}>
      {props.title}
    </strong>
  );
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
