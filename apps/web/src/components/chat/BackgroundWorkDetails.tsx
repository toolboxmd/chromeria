import {
  type EnvironmentId,
  type OrchestrationV2PendingBackgroundTask,
  NodeId,
  type OrchestrationV2TurnItem,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { findBackgroundSubagentItem } from "@t3tools/client-runtime/state/remote-tasks";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { ThreadStructure } from "@t3tools/client-runtime/state/shell";
import { backgroundWorkHoldsCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { T, useGT } from "gt-react";
import { useState } from "react";

import { useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";
import { useAtomValue } from "@effect/atom-react";
import { environmentThreadDetails } from "../../state/threads";
import { useSubagentOpen } from "./useSubagentOpen";
import { Button, InlineButton } from "../ui/button";
import {
  Dialog,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
  DialogTrigger,
} from "../ui/dialog";
import { CommandOutputPanel, useCommandOutputStreaming } from "./CommandOutputPanel";
import { ShellCommandBlock } from "./ShellCommandBlock";

function RemoteSubagentOpenButton(props: {
  readonly parentRef: ScopedThreadRef;
  readonly item: Extract<OrchestrationV2TurnItem, { type: "subagent" }> | undefined;
  readonly task: Extract<OrchestrationV2PendingBackgroundTask, { kind: "subagent" }>;
  readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
  readonly onOpened: () => void;
}) {
  const { item, parentRef, task } = props;
  const taskId = item?.subagentId ?? NodeId.make(task.taskId);
  const agent = useAtomValue(
    environmentThreadDetails.threadAtom(parentRef),
    (thread) => thread?.projection.subagents.find((candidate) => candidate.id === taskId) ?? null,
  );
  const childThreadId = task.childThreadId;
  const environmentId = task.childEnvironmentId;
  const child =
    item === undefined
      ? null
      : {
          ...item,
          id: item.subagentId,
          remoteChild:
            item.remoteChild !== undefined &&
            item.remoteChild.threadId === undefined &&
            childThreadId !== undefined &&
            item.remoteChild.environmentId === environmentId
              ? { ...item.remoteChild, threadId: childThreadId }
              : item.remoteChild,
        };
  const navigation = useSubagentOpen(
    parentRef,
    agent ?? child,
    props.onOpenThread,
    childThreadId === undefined
      ? null
      : { threadId: childThreadId, environmentId: environmentId ?? null },
  );
  const trigger = useSideThreadTrigger();
  if (!navigation.canOpen) return null;
  return (
    <>
      <Button
        size="sm"
        variant="outline"
        {...trigger(
          (intent) => {
            if (!navigation.source) props.onOpened();
            navigation.openWithIntent(intent);
          },
          { panel: navigation.readOnly },
        )}
      >
        <T>Open subagent</T>
      </Button>
      {navigation.viewer}
    </>
  );
}

export function BackgroundWorkDetails(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly tasks: ReadonlyArray<OrchestrationV2PendingBackgroundTask>;
  readonly turnItems: ThreadStructure["turnItems"];
  readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
}) {
  const gt = useGT();
  const kindLabel = (kind: string) => {
    switch (kind) {
      case "subagent":
        return gt("subagent", { $context: "kind of background work" });
      case "command":
        return gt("command", { $context: "kind of background work" });
      case "monitor":
        return gt("monitor", { $context: "kind of background work" });
      case "background_task":
        return gt("background task", { $context: "kind of background work" });
      default:
        return kind.replaceAll("_", " ");
    }
  };
  const [open, setOpen] = useState(false);
  const streamsOutput = useCommandOutputStreaming(props.environmentId);
  const parentRef = scopeThreadRef(props.environmentId, props.threadId);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger render={<InlineButton />}>
        <T>Details</T>
      </DialogTrigger>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>
            <T>Background work</T>
          </DialogTitle>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-5">
            {props.tasks.map((task) => {
              const item =
                task.kind === "subagent"
                  ? findBackgroundSubagentItem(props.turnItems, task.taskId, task.itemId)
                  : props.turnItems.findLast((candidate) =>
                      task.itemId === undefined
                        ? (candidate.nativeItemRef?.nativeId || candidate.id) ===
                          (task.nativeItemId ?? task.taskId)
                        : candidate.id === task.itemId,
                    );
              const command =
                task.command ?? (item?.type === "command_execution" ? item.input : undefined);
              const description = task.description?.trim();
              const title =
                description && description !== command?.trim()
                  ? description
                  : command
                    ? gt("Command", { $context: "title of a background shell command" })
                    : kindLabel(task.kind);
              const itemId =
                task.itemId ?? (item?.type === "command_execution" ? item.id : undefined);
              // Fork: a remote child's thread id names a thread in its own environment.
              const childThreadId =
                task.kind === "subagent" &&
                (task.childEnvironmentId === undefined ||
                  task.childEnvironmentId === props.environmentId)
                  ? task.childThreadId
                  : undefined;
              return (
                <section key={task.taskId} className="space-y-2 text-sm">
                  <div className="flex items-baseline justify-between gap-3">
                    <h3 className="font-medium">{title}</h3>
                    <span className="shrink-0 text-xs text-muted-foreground">
                      {backgroundWorkHoldsCompletion([task])
                        ? gt("Waiting", { $context: "status of background work" })
                        : gt("Running", { $context: "status of background work" })}
                    </span>
                  </div>
                  {command ? (
                    <div className="rounded-md border border-border bg-muted/20 p-3 font-mono text-xs whitespace-pre-wrap break-words">
                      <ShellCommandBlock command={command} />
                    </div>
                  ) : null}
                  {itemId && streamsOutput && item?.status === "running" ? (
                    <div className="font-mono text-xs whitespace-pre-wrap break-words">
                      <CommandOutputPanel
                        environmentId={props.environmentId}
                        threadId={task.sourceThreadId ?? item?.threadId ?? props.threadId}
                        itemId={itemId}
                      />
                    </div>
                  ) : null}
                  {childThreadId ? (
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={() => {
                        setOpen(false);
                        props.onOpenThread(childThreadId);
                      }}
                    >
                      <T>Open subagent</T>
                    </Button>
                  ) : task.kind === "subagent" ? (
                    <RemoteSubagentOpenButton
                      parentRef={parentRef}
                      item={item?.type === "subagent" ? item : undefined}
                      task={task}
                      onOpenThread={props.onOpenThread}
                      onOpened={() => setOpen(false)}
                    />
                  ) : null}
                </section>
              );
            })}
          </div>
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}
