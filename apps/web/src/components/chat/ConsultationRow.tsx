import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import {
  type ConsultationLineState,
  consultationLine,
} from "@t3tools/client-runtime/state/consultation";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { part, plural, T, useGT, Var } from "gt-react";
import {
  CheckIcon,
  ChevronRightIcon,
  CircleStopIcon,
  type LucideIcon,
  MessagesSquareIcon,
  XIcon,
} from "lucide-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { use } from "react";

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
};

const selectTitles = (result: AsyncResult.AsyncResult<Record<ThreadId, string>, unknown>) =>
  AsyncResult.getOrElse(result, () => null);

/** Fork: one consultation in the asking chat. It reads its side chat itself, so only it follows. */
export function ConsultationRow(props: {
  readonly environmentId: EnvironmentId;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "thread_created" }>;
  readonly onOpenThread: (
    threadId: ThreadId,
    environmentId?: EnvironmentId,
    intent?: SideThreadOpenIntent,
  ) => void;
}) {
  const { item } = props;
  const gt = useGT();
  const trigger = useSideThreadTrigger();
  // Read-only timelines (guest page, linked pane) have no environment to ask.
  const canOpenThreads = use(SideThreadsOpenContext);
  const sideChatRef = scopeThreadRef(props.environmentId, item.targetThreadId);
  const sideChat = useQuietThreadShell(canOpenThreads ? sideChatRef : null);
  // Shells leave out archived threads too, so only the server's answer says one is deleted.
  const titles = useEnvironmentQuerySelector(
    canOpenThreads && sideChat === null
      ? orchestrationEnvironment.threadTitles({
          environmentId: props.environmentId,
          input: { threadIds: [item.targetThreadId] },
        })
      : null,
    selectTitles,
  );
  const deleted = titles !== null && !Object.hasOwn(titles, item.targetThreadId);
  const line = consultationLine(item, sideChat?.source ?? null, deleted);
  if (line === null) return null;

  const title = line.consultedTitle?.trim() || gt`Untitled thread`;
  const [Icon, iconClassName] = STATE_ICONS[line.state];
  const row = {
    icon: <Icon aria-hidden className={cn("size-4 shrink-0", iconClassName)} />,
    label: <ConsultationText state={line.state} title={title} />,
  };
  const count =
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
    );
  if (!canOpenThreads || !line.canOpen) {
    return <WorkLogRow data-v2-item-type={item.type} {...row} trailing={count} />;
  }
  return (
    <WorkLogButton
      data-v2-item-type={item.type}
      {...row}
      trailing={
        <>
          {count}
          <ChevronRightIcon
            aria-hidden
            className="size-3.5 shrink-0 text-icon-muted rtl:rotate-180"
          />
        </>
      }
      {...trigger((intent) => props.onOpenThread(line.sideChatId, undefined, intent))}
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
