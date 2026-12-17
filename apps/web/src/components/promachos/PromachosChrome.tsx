import { useAtomValue } from "@effect/atom-react";
import {
  findPromachosNoticeSubagent,
  PROMACHOS_AGENT_ICON as AGENT,
  type PromachosNotice,
  type PromachosNoticeTone,
} from "@t3tools/client-runtime/promachos/items";
import { promachosStatusText } from "@t3tools/client-runtime/promachos/status";
import type {
  EnvironmentId,
  ScopedThreadRef,
  ThreadId,
  VoiceCallReceipt,
} from "@t3tools/contracts";
import { useGT, useLocale } from "gt-react";
import { AudioLinesIcon, CheckIcon, ChevronRightIcon } from "lucide-react";
import { useState, type MouseEvent } from "react";

import { observeVisibleAnimation } from "../../lib/visibleAnimation";
import { environmentThreadDetails } from "../../state/threads";
import { ActivityShimmerOverlay } from "../chat/TimelineRowParts";
import { useSubagentOpen } from "../chat/useSubagentOpen";
import { formatVoiceCallDuration } from "./voice/promachosVoiceRpc";
import { PromachosVoiceTranscriptSheet } from "./voice/PromachosVoiceTranscriptSheet";

/** The chat's centered name pill: the conversation's title. */
export function PromachosTitlePill({
  title,
  label,
  onClick,
}: {
  title: string;
  label: string;
  onClick?: ((event: MouseEvent<HTMLButtonElement>) => void) | undefined;
}) {
  return (
    <button
      type="button"
      aria-label={label}
      aria-haspopup={onClick ? "menu" : undefined}
      disabled={onClick === undefined}
      onClick={onClick}
      className="inline-flex h-10 min-w-0 max-w-80 items-center rounded-full border bg-card px-4 shadow-xs/5 enabled:cursor-pointer enabled:hover:bg-accent focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
    >
      <span className="min-w-0 truncate font-medium text-sm">{title}</span>
    </button>
  );
}

/** The look of a round floating control, for a trigger that renders its own button. */
export const PROMACHOS_ROUND_BUTTON_CLASS_NAME =
  "inline-flex size-10 shrink-0 cursor-pointer items-center justify-center rounded-full border bg-card shadow-xs/5 hover:bg-accent focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring [&_svg]:size-4.5";

/** One line under the user's message while he works, naming his current step. */
export function PromachosStatusLine({
  label,
  typing,
}: {
  label?: string | undefined;
  typing: boolean;
}) {
  const gt = useGT();
  const text = typing ? gt`Typing…` : (promachosStatusText(label) ?? gt`Working`);
  return (
    <div className="flex min-h-9 items-center gap-2.5 py-1" role="status" aria-label={text}>
      {typing ? (
        <span aria-hidden className="flex items-center gap-1 px-1 text-muted-foreground">
          <span className="size-1.5 rounded-full bg-current opacity-40" />
          <span className="size-1.5 rounded-full bg-current opacity-70" />
          <span className="size-1.5 rounded-full bg-current" />
        </span>
      ) : null}
      <span
        ref={observeVisibleAnimation}
        className="relative min-w-0 overflow-hidden whitespace-nowrap text-muted-foreground text-sm"
      >
        {text}
        <ActivityShimmerOverlay>{text}</ActivityShimmerOverlay>
      </span>
    </div>
  );
}

function lineTime(input: string, locale: string, today: string, yesterday: string) {
  const at = new Date(input);
  if (Number.isNaN(at.getTime())) return "";
  const time = at.toLocaleTimeString(locale, { hour: "numeric", minute: "2-digit" });
  const now = new Date();
  const dayBefore = new Date(now);
  dayBefore.setDate(now.getDate() - 1);
  if (at.toDateString() === now.toDateString()) return `${today} ${time}`;
  if (at.toDateString() === dayBefore.toDateString()) return `${yesterday} ${time}`;
  return `${at.toLocaleDateString(locale, { month: "short", day: "numeric" })} ${time}`;
}

/** A gray line between groups: centered timestamps, or left-aligned events without a message. */
export function PromachosLine(
  props: { kind: "time"; at: string } | { kind: "notice"; label: string },
) {
  const gt = useGT();
  const locale = useLocale();
  return (
    <div
      className={
        props.kind === "time"
          ? "flex min-w-0 max-w-full items-center justify-center py-2 text-muted-foreground/80 text-xs"
          : "flex min-w-0 max-w-full items-center justify-start px-4 py-2 text-muted-foreground/80 text-xs"
      }
    >
      <span className="min-w-0 truncate">
        {props.kind === "time"
          ? lineTime(
              props.at,
              locale,
              gt({ context: "time line in a chat, before a time of day" })`Today`,
              gt({ context: "time line in a chat, before a time of day" })`Yesterday`,
            )
          : props.label}
      </span>
    </div>
  );
}

function PromachosAgentBadgeMark({ tone }: { tone: PromachosNoticeTone }) {
  const { cx, cy, r } = AGENT.badge;
  switch (tone) {
    case "running":
      return (
        <>
          <circle cx={cx} cy={cy} r={r} fill={AGENT.running.fill} />
          {AGENT.running.dotsX.map((x) => (
            <circle key={x} cx={x} cy={cy} r={AGENT.running.dotR} fill={AGENT.running.dot} />
          ))}
        </>
      );
    case "completed":
    case "warning":
      return (
        <>
          <circle cx={cx} cy={cy} r={r} fill={AGENT[tone].fill} />
          <path d={AGENT[tone].path} stroke={AGENT.badgeMark} />
        </>
      );
    case "failed":
      return (
        <>
          <circle cx={cx} cy={cy} r={r} fill={AGENT.failed.fill} />
          <path d={AGENT.failed.path} stroke={AGENT.badgeMark} />
          <circle cx={cx} cy={AGENT.failed.dotY} r={1} fill={AGENT.badgeMark} />
        </>
      );
    case "neutral":
      return null;
  }
}

/** The robot head that marks another agent's work, badged with how that work stands. */
function PromachosAgentIndicator({ tone }: { tone: PromachosNoticeTone }) {
  return (
    <svg
      aria-hidden="true"
      data-promachos-agent-icon={tone}
      width={AGENT.size}
      height={AGENT.size}
      viewBox={AGENT.viewBox}
      fill="none"
      strokeWidth={AGENT.strokeWidth}
      strokeLinecap="round"
      strokeLinejoin="round"
      overflow="visible"
      className="shrink-0 text-muted-foreground"
    >
      <rect {...AGENT.head} stroke="currentColor" />
      <path d={AGENT.ears} stroke="currentColor" />
      <path d={AGENT.eyes} stroke="currentColor" />
      {tone === "neutral" ? null : (
        <circle {...AGENT.badge} stroke="var(--background)" strokeWidth={3} />
      )}
      <PromachosAgentBadgeMark tone={tone} />
    </svg>
  );
}

function PromachosNoticeIndicator({ notice }: { notice: PromachosNotice }) {
  if (notice.agent) return <PromachosAgentIndicator tone={notice.tone} />;
  switch (notice.tone) {
    case "completed":
      return (
        <CheckIcon aria-hidden="true" className="size-3 shrink-0 text-success-foreground/80" />
      );
    case "failed":
      return (
        <span aria-hidden="true" className="size-1.5 shrink-0 rounded-full bg-destructive/80" />
      );
    case "warning":
      return <span aria-hidden="true" className="size-1.5 shrink-0 rounded-full bg-warning/80" />;
    case "running":
      return <span aria-hidden="true" className="size-1.5 shrink-0 rounded-full bg-primary/70" />;
    case "neutral":
      return null;
  }
}

function PromachosNoticeRowContent({
  notice,
  onOpen,
}: {
  notice: PromachosNotice;
  onOpen?: (() => void) | undefined;
}) {
  return (
    <div
      className="flex min-w-0 max-w-full items-center justify-start px-1 py-1 text-muted-foreground/80 text-xs"
      data-promachos-notice-line=""
      data-promachos-notice-tone={notice.tone}
    >
      {onOpen !== undefined ? (
        <button
          type="button"
          onClick={onOpen}
          className="inline-flex min-w-0 max-w-full cursor-pointer items-center gap-1.5 rounded-full px-3 py-0.5 text-muted-foreground/85 transition-colors hover:bg-accent/60 hover:text-foreground focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          <PromachosNoticeIndicator notice={notice} />
          <span className="min-w-0 truncate">{notice.label}</span>
          <ChevronRightIcon aria-hidden="true" className="size-3 shrink-0 opacity-60" />
        </button>
      ) : (
        <div className="inline-flex min-w-0 max-w-full items-center gap-1.5 px-3 py-0.5">
          <PromachosNoticeIndicator notice={notice} />
          <span className="min-w-0 truncate">{notice.label}</span>
        </div>
      )}
    </div>
  );
}

const noopOpenThread = () => undefined;

function PromachosLinkedNoticeLine({
  notice,
  parentRef,
  onOpenThread,
}: {
  notice: PromachosNotice;
  parentRef: ScopedThreadRef;
  onOpenThread?: ((threadId: ThreadId, environmentId?: EnvironmentId) => void) | undefined;
}) {
  const agent = useAtomValue(environmentThreadDetails.threadAtom(parentRef), (thread) =>
    findPromachosNoticeSubagent(notice.target, thread?.projection.subagents),
  );
  // Inherited subagent items on forked threads have no fork-local subagent record, so strip
  // `launch` to route via linked-read instead of querying RemoteTaskViewer with the fork's parentThreadId.
  const openAgent =
    agent ??
    (notice.target?.remoteChild !== undefined && notice.target.subagentId !== undefined
      ? {
          id: notice.target.subagentId,
          threadId: parentRef.threadId,
          childThreadId:
            notice.target.threadId !== undefined && notice.target.environmentId === null
              ? notice.target.threadId
              : null,
          remoteChild: {
            ...notice.target.remoteChild,
            launch: undefined,
          },
          title: notice.label,
          result: null,
        }
      : null);
  const fallback =
    notice.target?.threadId !== undefined
      ? {
          threadId: notice.target.threadId,
          environmentId: notice.target.environmentId ?? null,
        }
      : null;
  const navigation = useSubagentOpen(
    parentRef,
    openAgent,
    onOpenThread ?? noopOpenThread,
    fallback,
  );
  return (
    <>
      {navigation.viewer}
      <PromachosNoticeRowContent
        notice={notice}
        onOpen={navigation.canOpen && onOpenThread !== undefined ? navigation.open : undefined}
      />
    </>
  );
}

function PromachosDirectNoticeLine({
  notice,
  onOpenThread,
}: {
  notice: PromachosNotice;
  onOpenThread?: ((threadId: ThreadId, environmentId?: EnvironmentId) => void) | undefined;
}) {
  const fallback =
    notice.target?.threadId !== undefined
      ? {
          threadId: notice.target.threadId,
          environmentId: notice.target.environmentId ?? null,
        }
      : null;
  const navigation = useSubagentOpen(null, null, onOpenThread ?? noopOpenThread, fallback);
  return (
    <PromachosNoticeRowContent
      notice={notice}
      onOpen={navigation.canOpen && onOpenThread !== undefined ? navigation.open : undefined}
    />
  );
}

function PromachosVoiceReceiptNoticeLine({
  notice,
  receipt,
  parentRef,
}: {
  notice: PromachosNotice;
  receipt: VoiceCallReceipt;
  parentRef: ScopedThreadRef;
}) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const receiptTitle = receipt.title.trim() || gt`Voice chat`;
  const receiptLabel = `${receiptTitle} · ${formatVoiceCallDuration(receipt.durationSeconds)}`;
  return (
    <>
      <div
        className="flex min-w-0 max-w-full items-center justify-start px-1 py-1 text-muted-foreground/80 text-xs"
        data-promachos-notice-line=""
        data-promachos-notice-tone={notice.tone}
      >
        <button
          type="button"
          data-promachos-voice-receipt="true"
          onClick={() => setOpen(true)}
          className="inline-flex min-w-0 max-w-full cursor-pointer items-center gap-1.5 rounded-full px-3 py-0.5 text-muted-foreground/85 transition-colors hover:bg-accent/60 hover:text-foreground focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
        >
          <AudioLinesIcon aria-hidden="true" className="size-3 shrink-0 opacity-75" />
          <span className="min-w-0 truncate">{receiptLabel}</span>
          <ChevronRightIcon aria-hidden="true" className="size-3 shrink-0 opacity-60" />
        </button>
      </div>
      {open ? (
        <PromachosVoiceTranscriptSheet
          open={open}
          onOpenChange={setOpen}
          receipt={receipt}
          environmentId={parentRef.environmentId}
          threadId={parentRef.threadId}
        />
      ) : null}
    </>
  );
}

/** Compact, column-fitted inline status line for Promachos mode (clickable when a child thread resolves). */
export function PromachosNoticeLine({
  notice,
  parentRef,
  onOpenThread,
}: {
  notice: PromachosNotice;
  parentRef: ScopedThreadRef | null;
  onOpenThread?: ((threadId: ThreadId, environmentId?: EnvironmentId) => void) | undefined;
}) {
  if (notice.voiceCallReceipt !== undefined && parentRef !== null) {
    return (
      <PromachosVoiceReceiptNoticeLine
        notice={notice}
        receipt={notice.voiceCallReceipt}
        parentRef={parentRef}
      />
    );
  }
  if (notice.target !== undefined && parentRef !== null) {
    return (
      <PromachosLinkedNoticeLine
        notice={notice}
        parentRef={parentRef}
        onOpenThread={onOpenThread}
      />
    );
  }
  if (notice.target !== undefined) {
    return <PromachosDirectNoticeLine notice={notice} onOpenThread={onOpenThread} />;
  }
  return <PromachosNoticeRowContent notice={notice} />;
}
