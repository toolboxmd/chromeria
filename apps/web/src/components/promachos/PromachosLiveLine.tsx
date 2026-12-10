import {
  promachosJobLabel,
  promachosJobsTitle,
  type PromachosJob,
} from "@t3tools/client-runtime/promachos/jobs";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { T } from "gt-react";
import { CircleDashedIcon } from "lucide-react";
import { Fragment } from "react";

import { m, type MessageResolver } from "~/i18n/messages";
import type { ThreadNowItem } from "../chat/ThreadNow";
import { InlineButton } from "../ui/button";

/**
 * Fork (promachos-mode): the live line, "Working on N things", in the background-work slot of a
 * Promachos chat. Each job shows its newest status line; a single task opens its child thread.
 */
export function promachosLiveLineNowItem(
  input: {
    readonly threadId: ThreadId;
    readonly jobs: ReadonlyArray<PromachosJob>;
    readonly stopDisabled: boolean;
    readonly stopping: boolean;
    readonly onStop: () => Promise<void>;
    readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
  },
  resolve: MessageResolver = m,
): ThreadNowItem | null {
  if (input.jobs.length === 0) return null;
  return {
    id: `promachos-live-line:${input.threadId}`,
    icon: <CircleDashedIcon />,
    title: promachosJobsTitle(input.jobs.length, resolve),
    description: input.jobs.map((job, index) => {
      const label = promachosJobLabel(job, resolve);
      const { open } = job;
      return (
        <Fragment key={`${job.kind}:${job.id}`}>
          {index > 0 ? " · " : null}
          {open === null ? (
            <span data-promachos-job={job.kind}>{label}</span>
          ) : (
            <button
              type="button"
              data-promachos-job={job.kind}
              className="cursor-pointer hover:text-foreground hover:underline"
              onClick={() => input.onOpenThread(open.threadId, open.environmentId ?? undefined)}
            >
              {label}
            </button>
          )}
        </Fragment>
      );
    }),
    actions: (
      <InlineButton disabled={input.stopDisabled} onClick={() => void input.onStop()}>
        {input.stopping ? <T>Stopping...</T> : <T context="verb, stops background work">Stop</T>}
      </InlineButton>
    ),
  };
}
