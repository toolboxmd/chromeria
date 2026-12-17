import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  PROMACHOS_AGENT_ICON as AGENT,
  resolvePromachosNoticeTarget,
  type PromachosNotice,
  type PromachosNoticeTone,
} from "@t3tools/client-runtime/promachos/items";
import { promachosStatusText } from "@t3tools/client-runtime/promachos/status";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { useGT, useLocale } from "gt-react-native";
import { use } from "react";
import { Pressable, View, type ColorValue } from "react-native";
import Svg, { Circle, Path, Rect } from "react-native-svg";
import { useResolveClassNames, withUniwind } from "uniwind";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { cn } from "../../lib/cn";
import { environmentThreadDetails } from "../../state/threads";
import { ShimmeringWorkContent } from "../threads/thread-work-log";
import { useOpenThreadLink } from "../threads/useOpenThreadLink";
import { PromachosChatContext } from "./PromachosChatContext";

/** One line under the user's message while he works, naming his current step. */
export function PromachosStatusLine(props: {
  readonly label: string | undefined;
  readonly iconSubtleColor: ColorValue;
  /** Just before his reply: dots and "Typing…" in place of his step. */
  readonly typing?: boolean;
}) {
  const gt = useGT();
  return (
    <View className="flex-row items-center gap-2.5">
      {props.typing ? (
        <View className="flex-row items-center gap-1 px-1">
          <View className="size-1.5 rounded-full bg-foreground-tertiary opacity-40" />
          <View className="size-1.5 rounded-full bg-foreground-tertiary opacity-70" />
          <View className="size-1.5 rounded-full bg-foreground-tertiary" />
        </View>
      ) : null}
      <ShimmeringWorkContent
        className="min-w-0 flex-1"
        textClassName="text-base text-foreground-secondary"
        icon="brain"
        iconSubtleColor={props.iconSubtleColor}
        label={props.typing ? gt`Typing…` : (promachosStatusText(props.label) ?? gt`Working`)}
        showIcon={false}
      />
    </View>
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

/** A centered gray line between groups: the time they start, or an event without a message. */
export function PromachosLine(
  props:
    | { readonly kind: "time"; readonly at: string }
    | { readonly kind: "notice"; readonly label: string },
) {
  const gt = useGT();
  const locale = useLocale();
  const promachos = use(PromachosChatContext);
  return (
    <View
      // A Promachos chat spaces its rows itself; in an ordinary chat the line keeps its own room.
      className={cn(
        "min-w-0 max-w-full flex-row items-center justify-center",
        !promachos && "py-2",
      )}
    >
      <Text
        numberOfLines={1}
        ellipsizeMode="tail"
        className="min-w-0 shrink text-sm text-foreground-tertiary"
      >
        {props.kind === "time"
          ? lineTime(
              props.at,
              locale,
              gt({ context: "time line in a chat, before a time of day" })`Today`,
              gt({ context: "time line in a chat, before a time of day" })`Yesterday`,
            )
          : props.label}
      </Text>
    </View>
  );
}

const ThemedSvg = withUniwind(Svg);

function PromachosAgentBadgeMark({ tone }: { readonly tone: PromachosNoticeTone }) {
  const { cx, cy, r } = AGENT.badge;
  switch (tone) {
    case "running":
      return (
        <>
          <Circle cx={cx} cy={cy} r={r} fill={AGENT.running.fill} />
          {AGENT.running.dotsX.map((x) => (
            <Circle key={x} cx={x} cy={cy} r={AGENT.running.dotR} fill={AGENT.running.dot} />
          ))}
        </>
      );
    case "completed":
    case "warning":
      return (
        <>
          <Circle cx={cx} cy={cy} r={r} fill={AGENT[tone].fill} />
          <Path d={AGENT[tone].path} stroke={AGENT.badgeMark} />
        </>
      );
    case "failed":
      return (
        <>
          <Circle cx={cx} cy={cy} r={r} fill={AGENT.failed.fill} />
          <Path d={AGENT.failed.path} stroke={AGENT.badgeMark} />
          <Circle cx={cx} cy={AGENT.failed.dotY} r={1} fill={AGENT.badgeMark} />
        </>
      );
    case "neutral":
      return null;
  }
}

/** The robot head that marks another agent's work, badged with how that work stands. */
function PromachosAgentIndicator({ tone }: { readonly tone: PromachosNoticeTone }) {
  const page = useResolveClassNames("bg-screen").backgroundColor;
  return (
    <ThemedSvg
      width={AGENT.size}
      height={AGENT.size}
      viewBox={AGENT.viewBox}
      fill="none"
      strokeWidth={AGENT.strokeWidth}
      strokeLinecap="round"
      strokeLinejoin="round"
      style={{ overflow: "visible" }}
      colorClassName="accent-foreground-tertiary"
    >
      <Rect {...AGENT.head} stroke="currentColor" />
      <Path d={AGENT.ears} stroke="currentColor" />
      <Path d={AGENT.eyes} stroke="currentColor" />
      {tone === "neutral" ? null : (
        <Circle
          {...AGENT.badge}
          stroke={page === undefined ? undefined : String(page)}
          strokeWidth={3}
        />
      )}
      <PromachosAgentBadgeMark tone={tone} />
    </ThemedSvg>
  );
}

function PromachosNoticeIndicator({ notice }: { readonly notice: PromachosNotice }) {
  if (notice.agent) return <PromachosAgentIndicator tone={notice.tone} />;
  switch (notice.tone) {
    case "completed":
      return <SymbolView name="checkmark" size={12} tintColorClassName="accent-emerald-500" />;
    case "failed":
      return <View className="size-1.5 shrink-0 rounded-full bg-danger-foreground" />;
    case "warning":
      return <View className="size-1.5 shrink-0 rounded-full bg-warning-foreground" />;
    case "running":
      return <View className="size-1.5 shrink-0 rounded-full bg-foreground-secondary" />;
    case "neutral":
      return null;
  }
}

function PromachosNoticeRowContent(props: {
  readonly notice: PromachosNotice;
  readonly onPress?: (() => void) | undefined;
}) {
  const promachos = use(PromachosChatContext);
  const content = (
    <>
      <PromachosNoticeIndicator notice={props.notice} />
      <Text
        numberOfLines={1}
        ellipsizeMode="tail"
        className="min-w-0 shrink text-xs text-foreground-tertiary"
      >
        {props.notice.label}
      </Text>
      {props.onPress ? (
        <SymbolView
          name="chevron.right"
          size={11}
          tintColorClassName="accent-foreground-tertiary"
        />
      ) : null}
    </>
  );
  return (
    <View
      className={cn(
        "min-w-0 max-w-full flex-row items-center justify-center",
        !promachos && "py-2",
      )}
    >
      {props.onPress ? (
        <Pressable
          accessibilityRole="button"
          onPress={props.onPress}
          className="min-w-0 max-w-full flex-row items-center gap-1.5 rounded-full px-2.5 py-0.5 active:opacity-70"
        >
          {content}
        </Pressable>
      ) : (
        <View className="min-w-0 max-w-full flex-row items-center gap-1.5 px-2.5 py-0.5">
          {content}
        </View>
      )}
    </View>
  );
}

function PromachosLinkedNoticeLine(props: {
  readonly notice: PromachosNotice;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const openThreadLink = useOpenThreadLink(props.environmentId);
  const target = useAtomValue(
    environmentThreadDetails.threadAtom(scopeThreadRef(props.environmentId, props.threadId)),
    (thread) => resolvePromachosNoticeTarget(props.notice.target, thread?.projection.subagents),
  );
  return (
    <PromachosNoticeRowContent
      notice={props.notice}
      onPress={
        target === null
          ? undefined
          : () =>
              openThreadLink(
                scopeThreadRef(target.environmentId ?? props.environmentId, target.threadId),
              )
      }
    />
  );
}

/** Compact, column-fitted inline status line for Promachos mode (tappable when a child thread resolves). */
export function PromachosNoticeLine(props: {
  readonly notice: PromachosNotice;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  if (props.notice.target !== undefined) {
    return (
      <PromachosLinkedNoticeLine
        notice={props.notice}
        environmentId={props.environmentId}
        threadId={props.threadId}
      />
    );
  }
  return <PromachosNoticeRowContent notice={props.notice} />;
}
