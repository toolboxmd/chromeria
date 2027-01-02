import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  PROMACHOS_AGENT_ICON as AGENT,
  resolvePromachosNoticeTarget,
  type PromachosNotice,
  type PromachosNoticeTone,
} from "@t3tools/client-runtime/promachos/items";
import { promachosStatusText } from "@t3tools/client-runtime/promachos/status";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { msg, useGT, useLocale, useMessages } from "gt-react-native";
import { use } from "react";
import { Pressable, View, type ColorValue } from "react-native";
import Svg, { Circle, Rect } from "react-native-svg";
import { useResolveClassNames, withUniwind } from "uniwind";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { cn } from "../../lib/cn";
import { environmentThreadDetails } from "../../state/threads";
import { SubagentStatusDot } from "../threads/SubagentStatusDot";
import { ShimmeringWorkContent } from "../threads/thread-work-log";
import { useOpenThreadLink } from "../threads/useOpenThreadLink";
import { PromachosChatContext } from "./PromachosChatContext";

/** One line under the user's message while he works, naming his current step. */
export function PromachosStatusLine(props: {
  readonly label: string | undefined;
  readonly iconSubtleColor: ColorValue;
  /** Just before his reply: dots and "Typing…" in place of his step. */
  readonly typing?: boolean;
  /** He is done; only the agents he started still run. */
  readonly done?: boolean;
  /** How many agents run now; absent while none does. */
  readonly agentsLabel?: string | undefined;
  readonly onOpenAgents?: (() => void) | undefined;
}) {
  const gt = useGT();
  const agents = props.agentsLabel ? (
    <PromachosAgentsLink label={props.agentsLabel} onPress={props.onOpenAgents} />
  ) : null;
  if (props.done) return <View className="flex-row">{agents}</View>;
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
      {agents}
    </View>
  );
}

/** The agents running now, opening the Agents sheet as a turn's row does in an ordinary chat. */
function PromachosAgentsLink(props: {
  readonly label: string;
  readonly onPress: (() => void) | undefined;
}) {
  const m = useMessages();
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={m(msg`Open agents, ${{ agents: props.label }}`)}
      accessibilityHint={m(msg("Opens this turn's subagents"))}
      onPress={props.onPress}
      className="min-h-[44px] shrink-0 flex-row items-center gap-1 active:opacity-70"
    >
      <SubagentStatusDot tone="working" halo />
      <Text numberOfLines={1} className="font-t3-medium text-sm tabular-nums text-foreground">
        {props.label}
      </Text>
      <SymbolView name="chevron.right" size={12} tintColorClassName="accent-foreground-tertiary" />
    </Pressable>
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

/** The soft visor-and-headphones robot head that marks another agent's work, with a status dot. */
function PromachosAgentIndicator({ tone }: { readonly tone: PromachosNoticeTone }) {
  const page = useResolveClassNames("bg-screen").backgroundColor;
  const foreground = useResolveClassNames("text-foreground").color;
  const backgroundColor = page === undefined ? undefined : String(page);
  const dotFill =
    tone === "neutral"
      ? null
      : tone === "running"
        ? foreground === undefined
          ? "currentColor"
          : String(foreground)
        : AGENT.tones[tone];
  return (
    <ThemedSvg
      width={AGENT.size}
      height={AGENT.size}
      viewBox={AGENT.viewBox}
      fill="none"
      style={{ overflow: "visible" }}
      colorClassName="accent-foreground-tertiary"
    >
      {AGENT.ears.map((ear) => (
        <Rect key={ear.x} {...ear} fill="currentColor" />
      ))}
      <Rect {...AGENT.head} fill="currentColor" stroke="currentColor" />
      <Rect {...AGENT.visor} fill="currentColor" />
      {AGENT.eyes.map((eye) => (
        <Rect key={eye.x} {...eye} fill={backgroundColor} />
      ))}
      {dotFill === null ? null : <Circle {...AGENT.dot} fill={dotFill} stroke={backgroundColor} />}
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
