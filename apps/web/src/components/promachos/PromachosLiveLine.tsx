import { useAtomValue } from "@effect/atom-react";
import {
  promachosJobLabel,
  promachosJobsTitle,
  type PromachosJob,
  type PromachosJobTask,
} from "@t3tools/client-runtime/promachos/jobs";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import type { EnvironmentId, ScopedThreadRef, ThreadId } from "@t3tools/contracts";
import { T, useMessages } from "gt-react";
import { CircleDashedIcon } from "lucide-react";
import { useState } from "react";

import { useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";
import { m, type MessageResolver } from "~/i18n/messages";
import { environmentThreadDetails } from "../../state/threads";
import type { ThreadNowItem } from "../chat/ThreadNow";
import { useSubagentOpen } from "../chat/useSubagentOpen";
import { Button, InlineButton } from "../ui/button";
import {
  Dialog,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
  DialogTrigger,
} from "../ui/dialog";

type OpenThread = (
  threadId: ThreadId,
  environmentId?: EnvironmentId,
  intent?: SideThreadOpenIntent,
) => void;

/** Opens one delegated task the way its other rows do: directly, as a linked read or the source viewer. */
function PromachosJobTaskButton(props: {
  readonly parentRef: ScopedThreadRef;
  readonly task: PromachosJobTask;
  readonly label: string;
  readonly onOpenThread: OpenThread;
  readonly onOpened: () => void;
}) {
  const agent = useAtomValue(
    environmentThreadDetails.threadAtom(props.parentRef),
    (thread) => thread?.projection.subagents.find((task) => task.id === props.task.id) ?? null,
  );
  // A provider's own subagent has no record here; its child thread still opens it.
  const navigation = useSubagentOpen(props.parentRef, agent, props.onOpenThread, props.task.child);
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
        {agent?.model ?? agent?.title ?? props.label}
      </Button>
      {navigation.viewer}
    </>
  );
}

/** The full jobs list, one tap away from the live line's single row. */
function PromachosJobsDetails(props: {
  readonly parentRef: ScopedThreadRef;
  readonly jobs: ReadonlyArray<PromachosJob>;
  readonly onOpenThread: OpenThread;
}) {
  const resolve = useMessages();
  const [open, setOpen] = useState(false);
  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger render={<InlineButton />}>
        <T>Details</T>
      </DialogTrigger>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{promachosJobsTitle(props.jobs.length, resolve)}</DialogTitle>
        </DialogHeader>
        <DialogPanel>
          <ul className="space-y-4">
            {props.jobs.map((job) => (
              <li
                key={`${job.kind}:${job.id}`}
                data-promachos-job={job.kind}
                className="space-y-2 text-sm"
              >
                <p className={job.needsUser ? "font-medium text-warning-foreground" : undefined}>
                  {promachosJobLabel(job, resolve)}
                </p>
                {job.tasks.length === 0 ? null : (
                  <div className="flex flex-wrap gap-2">
                    {job.tasks.map((task) => (
                      <PromachosJobTaskButton
                        key={task.id}
                        parentRef={props.parentRef}
                        task={task}
                        label={job.title}
                        onOpenThread={props.onOpenThread}
                        onOpened={() => setOpen(false)}
                      />
                    ))}
                  </div>
                )}
              </li>
            ))}
          </ul>
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}

/**
 * Fork (promachos-mode): the live line, "Working on N things", in the background-work slot of a
 * Promachos chat. Collapsed it shows the first job; Details lists every job and opens its tasks.
 */
export function promachosLiveLineNowItem(
  input: {
    readonly parentRef: ScopedThreadRef;
    readonly jobs: ReadonlyArray<PromachosJob>;
    readonly stopDisabled: boolean;
    readonly stopping: boolean;
    readonly onStop: () => Promise<void>;
    readonly onOpenThread: OpenThread;
  },
  resolve: MessageResolver = m,
): ThreadNowItem | null {
  const [first] = input.jobs;
  if (first === undefined) return null;
  return {
    id: `promachos-live-line:${input.parentRef.threadId}`,
    icon: <CircleDashedIcon />,
    title: promachosJobsTitle(input.jobs.length, resolve),
    description: promachosJobLabel(first, resolve),
    actions: (
      <>
        <PromachosJobsDetails
          parentRef={input.parentRef}
          jobs={input.jobs}
          onOpenThread={input.onOpenThread}
        />
        <InlineButton disabled={input.stopDisabled} onClick={() => void input.onStop()}>
          {input.stopping ? <T>Stopping...</T> : <T context="verb, stops background work">Stop</T>}
        </InlineButton>
      </>
    ),
  };
}
