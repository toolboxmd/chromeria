import type { IssueGroup, IssueGroupReason, IssueStatus } from "@t3tools/contracts/issueStatus";
import type { GitHubIssueState } from "@t3tools/contracts/issues";
import {
  BanIcon,
  BotIcon,
  CircleAlertIcon,
  CircleCheckIcon,
  CircleDotDashedIcon,
  CircleDotIcon,
  CircleIcon,
  CirclePauseIcon,
  CircleSlashIcon,
  EyeIcon,
  HandIcon,
  HourglassIcon,
  MessagesSquareIcon,
} from "lucide-react";
import { msg, useMessages, plural, part, type Msg } from "gt-react";

import type { MessageResolver } from "~/i18n/messages";
import { cn } from "~/lib/utils";
import { PullRequestGlyph } from "../pullRequest/pullRequestIcons";

/** GitHub's own three states, in its colors: open green, done purple, not planned grey. */
export const ISSUE_STATE_PRESENTATION = {
  open: {
    label: msg({ context: "issue status" })`Open`,
    toneClassName: "text-emerald-600 dark:text-emerald-300/90",
    Icon: CircleDotIcon,
  },
  done: {
    label: msg({ context: "issue status" })`Done`,
    toneClassName: "text-violet-600 dark:text-violet-300/90",
    Icon: CircleCheckIcon,
  },
  "not-planned": {
    label: msg({ context: "issue status" })`Not planned`,
    toneClassName: "text-zinc-500 dark:text-zinc-400/80",
    Icon: CircleSlashIcon,
  },
} as const satisfies Record<GitHubIssueState, unknown>;

export function IssueStateGlyph({
  state,
  className,
}: {
  state: GitHubIssueState;
  className?: string;
}) {
  const { Icon, label, toneClassName } = ISSUE_STATE_PRESENTATION[state];
  const messages = useMessages();
  return (
    <Icon
      aria-label={messages(label)}
      className={cn("size-4 shrink-0", toneClassName, className)}
    />
  );
}

/** The computed status (#29); Done and Not planned keep GitHub's own look. */
const ISSUE_STATUS_PRESENTATION = {
  done: ISSUE_STATE_PRESENTATION.done,
  "not-planned": ISSUE_STATE_PRESENTATION["not-planned"],
  "in-review": {
    label: msg({ context: "issue status" })`In review`,
    toneClassName: "text-amber-600 dark:text-amber-300/90",
    Icon: EyeIcon,
  },
  "in-progress": {
    label: msg({ context: "issue status" })`In progress`,
    toneClassName: "text-sky-600 dark:text-sky-300/90",
    Icon: CircleDotDashedIcon,
  },
  "waiting-for-merge": {
    label: msg({ context: "issue status" })`Waiting for merge`,
    toneClassName: "text-emerald-600 dark:text-emerald-300/90",
    Icon: PullRequestGlyph.merged,
  },
  "changes-requested": {
    label: msg({ context: "issue status" })`Changes requested`,
    toneClassName: "text-red-600 dark:text-red-300/90",
    Icon: CircleAlertIcon,
  },
  "waiting-for-review": {
    label: msg({ context: "issue status" })`Waiting for review`,
    toneClassName: "text-amber-600 dark:text-amber-300/90",
    Icon: PullRequestGlyph.pullRequest,
  },
  paused: {
    label: msg({ context: "issue status" })`Paused`,
    toneClassName: "text-zinc-500 dark:text-zinc-400/80",
    Icon: CirclePauseIcon,
  },
  blocked: {
    label: msg({ context: "issue status" })`Blocked`,
    toneClassName: "text-red-600 dark:text-red-300/90",
    Icon: BanIcon,
  },
  discussion: {
    label: msg({ context: "issue status" })`Discussion`,
    toneClassName: "text-sky-600 dark:text-sky-300/90",
    Icon: MessagesSquareIcon,
  },
  "to-do": {
    label: msg({ context: "issue status" })`To do`,
    toneClassName: "text-emerald-600 dark:text-emerald-300/90",
    Icon: CircleIcon,
  },
} as const satisfies Record<
  IssueStatus,
  { readonly label: string | Msg; readonly toneClassName: string; readonly Icon: unknown }
>;

export function IssueStatusGlyph({
  status,
  className,
}: {
  status: IssueStatus;
  className?: string;
}) {
  const { Icon, label, toneClassName } = ISSUE_STATUS_PRESENTATION[status];
  const messages = useMessages();
  return (
    <Icon
      aria-label={messages(label)}
      className={cn("size-4 shrink-0", toneClassName, className)}
    />
  );
}

/** Whose move it is; Done and Not planned keep GitHub's own look. */
export const ISSUE_GROUP_PRESENTATION = {
  "your-move": {
    label: msg({ context: "issue group: the user has to act next" })`Your move`,
    toneClassName: "text-amber-600 dark:text-amber-300/90",
    Icon: HandIcon,
  },
  "agents-working": {
    label: msg({ context: "issue group: agents act next" })`Agents working`,
    toneClassName: "text-sky-600 dark:text-sky-300/90",
    Icon: BotIcon,
  },
  waiting: {
    label: msg({ context: "issue group: held by a date or a third party" })`Waiting`,
    toneClassName: "text-zinc-500 dark:text-zinc-400/80",
    Icon: HourglassIcon,
  },
  blocked: {
    label: msg({ context: "issue group: blocked by other open Issues" })`Blocked`,
    toneClassName: "text-red-600 dark:text-red-300/90",
    Icon: BanIcon,
  },
  stalled: {
    label: msg({ context: "issue group: started, and nobody is moving it" })`Stalled`,
    toneClassName: "text-orange-600 dark:text-orange-300/90",
    Icon: CirclePauseIcon,
  },
  "nobody-on-it": {
    label: msg({ context: "issue group: free to start" })`Nobody on it`,
    toneClassName: "text-emerald-600 dark:text-emerald-300/90",
    Icon: CircleIcon,
  },
  done: ISSUE_STATE_PRESENTATION.done,
  "not-planned": ISSUE_STATE_PRESENTATION["not-planned"],
} as const satisfies Record<
  IssueGroup,
  { readonly label: string | Msg; readonly toneClassName: string; readonly Icon: unknown }
>;

export function IssueGroupGlyph({ group, className }: { group: IssueGroup; className?: string }) {
  const { Icon, toneClassName } = ISSUE_GROUP_PRESENTATION[group];
  return <Icon aria-hidden className={cn("size-4 shrink-0", toneClassName, className)} />;
}

const ISSUE_REASON_LABEL = {
  "needs-user": msg({ context: "why an Issue waits on the user" })`Needs you`,
  "thread-waits-on-user": msg("A thread is waiting for your answer"),
  waiting: msg({ context: "why an Issue cannot move: a date or a third party" })`Waiting`,
  "reviewed-checks-running": msg({
    context: "state of an Issue's pull request",
  })`Reviewed, checks running`,
  "reviewed-not-merged": msg({ context: "state of an Issue's pull request" })`Reviewed, not merged`,
  "last-thread-archived": msg("Last linked thread archived"),
} as const;

/**
 * Why a row sits in its group, as the row's second line says it: facts, never duties. A function
 * of the row's own resolver, not a component, so a list of hundreds of rows mounts no more for it.
 */
export function issueReasonLabel(reason: IssueGroupReason, resolve: MessageResolver): string {
  const blockedBy = (count: number) =>
    resolve(
      msg`${plural({ count }, { one: part`Blocked by ${{ count }} open Issue`, other: part`Blocked by ${{ count }} open Issues` })}`,
    );
  switch (reason.kind) {
    case "blocked":
      return blockedBy(reason.openBlockerCount);
    case "status": {
      const status = resolve(ISSUE_STATUS_PRESENTATION[reason.status].label);
      return reason.openBlockerCount > 0
        ? `${status} · ${blockedBy(reason.openBlockerCount)}`
        : status;
    }
    default:
      return resolve(ISSUE_REASON_LABEL[reason.kind]);
  }
}
