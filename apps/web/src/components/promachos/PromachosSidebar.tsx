import { PersonPicker } from "../people/PersonPicker";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { canSnooze } from "@t3tools/client-runtime/state/thread-settled";
import { settlePromise } from "@t3tools/client-runtime/state/runtime";
import type { ScopedProjectRef, ScopedThreadRef } from "@t3tools/contracts/environment";
import { useAtomValue } from "@effect/atom-react";
import { Link, useParams, useRouter } from "@tanstack/react-router";
import { msg, T, useGT, useLocale, useMessages, plural, part, type Msg } from "gt-react";
import {
  AlarmClockIcon,
  CheckIcon,
  ChevronDownIcon,
  ClockIcon,
  PlusIcon,
  Undo2Icon,
} from "lucide-react";
import { useRef, useState } from "react";

import { contextMenuSourceOf } from "../../contextMenuSource";
import { isElectron } from "../../env";
import { useNowMinute } from "../../hooks/useNowMinute";
import { useThreadActionMenu } from "../../hooks/useThreadActionMenu";
import { readLocalApi } from "../../localApi";
import { threadTriagePermitted } from "../../state/use-orchestration-command";
import { useServerConfigs, useVisibleThreadShells } from "../../state/entities";
import { environmentThreadShells } from "../../state/threads";
import { useOlderSettledShelf, useOlderSettledShelfGrowth } from "../../state/olderSettledShelf";
import { buildThreadRouteParams, resolveThreadRouteRef } from "../../threadRoutes";
import { cn } from "../../lib/utils";
import {
  hasUnseenCompletion,
  resolveThreadListRowStatus,
  type ThreadListStatus,
} from "@t3tools/client-runtime/state/thread-status";
import { useSnoozeWakeClock, visibleSidebarShelfThreads } from "../Sidebar.logic";
import { SidebarChromeFooter, SidebarChromeHeader } from "../sidebar/SidebarChrome";
import { useDraftTerminalLabels, useSidebarDrafts } from "../sidebar/SidebarDraftBlock";
import { SidebarThreadHeader } from "../sidebar/SidebarThreadHeader";
import { Button } from "../ui/button";
import { CollapsibleSectionHeader } from "../ui/collapsible-section-header";
import { SidebarContent, SidebarGroup, useSidebar } from "../ui/sidebar";
import { SharedThreadLabel } from "../people/SharedThreadLabel";
import { usePersonViewThreads } from "../people/usePersonView";
import {
  promachosConversationGroups,
  promachosConversations,
  promachosOlderSettledScopes,
} from "@t3tools/client-runtime/promachos/conversations";
import { PromachosDraftRows } from "./PromachosDrafts";
import {
  PROMACHOS_SEARCH_RESULT_ID_PREFIX,
  PromachosSearchResults,
  usePromachosSearch,
} from "./PromachosSearch";
import { PromachosSwipeRow, type PromachosSwipeAction } from "./PromachosSwipeRow";
import { usePromachosHome, useStartPromachosConversation } from "./promachosMode";

/** Promachos mode's sidebar: the home's conversations in Chromeria's own chrome. */
export function PromachosSidebar() {
  const { start, refs } = usePromachosHome();
  return (
    <>
      <SidebarChromeHeader isElectron={isElectron} />
      <PersonPicker />
      {start !== null ? (
        <PromachosConversationList start={start} homeRefs={refs} />
      ) : (
        <SidebarContent>
          <SidebarGroup>
            <p className="px-2 pt-1 pb-2 text-muted-foreground text-xs">
              <T>Choose the project that is the Promachos home to see his conversations.</T>
            </p>
            <div className="px-2">
              <Button size="sm" variant="outline" render={<Link to="/settings/promachos" />}>
                <T>Choose home</T>
              </Button>
            </div>
          </SidebarGroup>
        </SidebarContent>
      )}
      <SidebarChromeFooter isElectron={isElectron} />
    </>
  );
}

function PromachosConversationList({
  start,
  homeRefs,
}: {
  start: ScopedProjectRef;
  homeRefs: ReadonlyArray<ScopedProjectRef>;
}) {
  const gt = useGT();
  const resolve = useMessages();
  const locale = useLocale();
  const allThreads = useAtomValue(environmentThreadShells.threadShellsAtom);
  const threads = useVisibleThreadShells();
  const personThreads = usePersonViewThreads(threads);
  const conversations = promachosConversations(personThreads, homeRefs);
  const startConversation = useStartPromachosConversation();
  const { isMobile, setOpenMobile } = useSidebar();
  const routeThreadRef = useParams({
    strict: false,
    select: (params) => resolveThreadRouteRef(params),
  });
  const routeThreadKey = routeThreadRef ? scopedThreadKey(routeThreadRef) : null;
  const routeDraftId = useParams({ strict: false, select: (params) => params.draftId ?? null });
  const router = useRouter();
  const closeSheet = () => {
    if (isMobile) setOpenMobile(false);
  };
  // The home's unsent drafts are listed here and left out of the Code list.
  const draftTerminalLabels = useDraftTerminalLabels();
  const { draftIds, routeDraftComposer } = useSidebarDrafts(
    new Set(homeRefs.map((ref) => `${ref.environmentId}:${ref.projectId}`)),
    routeDraftId,
    draftTerminalLabels,
  );
  const searchInputRef = useRef<HTMLInputElement>(null);
  const search = usePromachosSearch(conversations, homeRefs, (threadRef) => {
    closeSheet();
    void router.navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams(threadRef),
    });
  });
  // Re-render each minute so the relative times stay true.
  useNowMinute();
  // The clock passes each wake time as it comes, so a woken conversation returns on time.
  const snoozeClockMs = useSnoozeWakeClock(conversations);
  const serverConfigs = useServerConfigs();
  const groups = promachosConversationGroups(conversations, {
    now: new Date(snoozeClockMs).toISOString(),
    supports: (environmentId) => serverConfigs.has(environmentId),
  });
  const [expanded, setExpanded] = useState({ snoozed: false, settled: false });
  // Shells leave older settled threads out; the Settled group pages them in, as the sidebar does.
  const [settledVisibleCount, setSettledVisibleCount] = useState(SETTLED_PAGE_COUNT);
  const olderSettled = useOlderSettledShelf({
    scopes: promachosOlderSettledScopes(homeRefs),
    expanded: expanded.settled,
    visibleCount: settledVisibleCount,
  });
  const listedSettled = groups.settled.filter(olderSettled.isListed);
  useOlderSettledShelfGrowth(olderSettled, listedSettled);
  // Counted against every loaded shell: a row the person or tag filter hides is still loaded.
  const settledCount = groups.settled.length + olderSettled.unloadedCount(allThreads);
  const pagedSettled = listedSettled.slice(0, settledVisibleCount);
  // The open conversation stays reachable when it sorts below the page.
  const openSettled = groups.settled.find(
    (thread) => scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)) === routeThreadKey,
  );
  const shownSettled =
    openSettled === undefined || pagedSettled.includes(openSettled)
      ? pagedSettled
      : [...pagedSettled, openSettled];
  // The open conversation's header owns renaming and guest sharing.
  const { openMenu, readMenu } = useThreadActionMenu({
    threadRef: null,
    projectCwd: null,
    canShareWithGuest: false,
  });
  // A swipe runs the same actions as the row's menu, so both report failures the same way.
  const runAction = (threadRef: ScopedThreadRef, action: "settle" | "unsettle" | "unsnooze") =>
    void readMenu(threadRef)?.run(action);
  const chooseSnooze = (threadRef: ScopedThreadRef, button: HTMLElement) => {
    const menu = readMenu(threadRef);
    const times = menu?.items.find((item) => item.id === "snooze")?.children;
    const api = readLocalApi();
    if (!menu || !times || !api) return;
    const { left, bottom } = button.getBoundingClientRect();
    void settlePromise(() => api.contextMenu.show(times, { x: left, y: bottom + 4 })).then(
      (picked) => {
        if (picked._tag === "Success" && picked.value !== null) void menu.run(picked.value);
      },
    );
  };
  const now = new Date(snoozeClockMs).toISOString();
  // The same actions the mobile list offers: settle and snooze, or the way back.
  const swipeActions = (
    thread: (typeof conversations)[number],
    group: ConversationGroup,
  ): { leading: PromachosSwipeAction | null; trailing: PromachosSwipeAction | null } => {
    if (!serverConfigs.has(thread.environmentId) || !threadTriagePermitted(thread.environmentId)) {
      return { leading: null, trailing: null };
    }
    const threadRef = scopeThreadRef(thread.environmentId, thread.id);
    const title = thread.title;
    const trailing: PromachosSwipeAction =
      group === "snoozed"
        ? {
            label: gt`Wake ${{ title }} now`,
            icon: <AlarmClockIcon />,
            tone: "primary",
            onAct: () => runAction(threadRef, "unsnooze"),
          }
        : group === "settled"
          ? {
              label: gt`Un-settle ${{ title }}`,
              icon: <Undo2Icon />,
              tone: "primary",
              onAct: () => runAction(threadRef, "unsettle"),
            }
          : {
              label: gt`Settle ${{ title }}`,
              icon: <CheckIcon />,
              tone: "primary",
              onAct: () => runAction(threadRef, "settle"),
            };
    return {
      leading:
        group !== "snoozed" && canSnooze(thread, { now })
          ? {
              label: gt`Choose when to snooze ${{ title }}`,
              icon: <ClockIcon />,
              tone: "secondary",
              onAct: (button) => chooseSnooze(threadRef, button),
            }
          : null,
      trailing,
    };
  };
  const renderConversation = (thread: (typeof conversations)[number], group: ConversationGroup) => {
    const threadRef = scopeThreadRef(thread.environmentId, thread.id);
    const threadKey = scopedThreadKey(threadRef);
    const status = resolveThreadListRowStatus(thread);
    const dot = status === "ready" && !hasUnseenCompletion(thread) ? null : DOT[status];
    // While he works or something needs the user, the row says so instead of quoting.
    const latest = status === "ready" ? thread.source.latestVisibleMessage : null;
    return (
      <li key={threadKey}>
        <PromachosSwipeRow {...swipeActions(thread, group)}>
          <Link
            to="/$environmentId/$threadId"
            params={buildThreadRouteParams(threadRef)}
            aria-current={threadKey === routeThreadKey ? "page" : undefined}
            onClick={closeSheet}
            onContextMenu={(event) => {
              event.preventDefault();
              openMenu(
                { x: event.clientX, y: event.clientY },
                contextMenuSourceOf(event),
                threadRef,
              );
            }}
            className="flex h-18 items-center px-3 hover:bg-accent/60 focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring aria-[current=page]:bg-accent"
          >
            <span className="flex min-w-0 flex-1 flex-col gap-0.5">
              <span className="flex items-baseline gap-2">
                <span className="min-w-0 flex-1 truncate font-medium text-base text-foreground">
                  {thread.title}
                </span>
                <SharedThreadLabel coOwners={thread.source.coOwners} />
                <span className="shrink-0 text-muted-foreground/70 text-xs tabular-nums">
                  {rowTime(thread.latestUserMessageAt ?? thread.updatedAt, locale)}
                </span>
              </span>
              <span className="flex items-center gap-2">
                <span className="min-w-0 flex-1 truncate text-muted-foreground text-sm">
                  {latest === null
                    ? resolve(PREVIEW[status])
                    : latest.noReply
                      ? gt`No reply`
                      : latest.role === "user"
                        ? gt({
                            context: "Promachos conversation preview of the user's own message",
                          })`You: ${{ text: latest.text }}`
                        : latest.text}
                </span>
                {dot ? (
                  <span
                    role="img"
                    aria-label={
                      status === "ready"
                        ? gt({ context: "Promachos conversation state" })`New reply`
                        : resolve(PREVIEW[status])
                    }
                    className={cn("size-2.5 shrink-0 rounded-full", dot)}
                  />
                ) : null}
              </span>
            </span>
          </Link>
        </PromachosSwipeRow>
      </li>
    );
  };

  return (
    <SidebarContent
      fixedHeader={
        <SidebarGroup className="z-[1]">
          <SidebarThreadHeader
            hasProjects={false}
            projectScope={null}
            newThread={{ label: gt`New conversation`, icon: <PlusIcon /> }}
            onNewThread={() => {
              closeSheet();
              void startConversation(start);
            }}
            newThreadDisabled={false}
            newThreadShortcutLabel={null}
            newThreadInProjectShortcutLabel={null}
            showNewThreadInProjectHint={false}
            searchInputRef={searchInputRef}
            searchQuery={search.query}
            onSearchQueryChange={search.setQuery}
            // The Promachos list keeps no recent searches.
            onSearchFocus={() => undefined}
            onSearchKeyDown={search.onKeyDown}
            isSearching={search.isSearching}
            searchResultCount={search.results.length}
            activeSearchResultIndex={search.activeIndex}
            onClearSearch={search.clear}
            searchResultIdPrefix={PROMACHOS_SEARCH_RESULT_ID_PREFIX}
          />
        </SidebarGroup>
      }
    >
      {search.isSearching ? (
        <SidebarGroup>
          <PromachosSearchResults
            search={search}
            routeThreadKey={routeThreadKey}
            isSettled={(thread) => groups.settled.includes(thread)}
            onContextMenu={(threadRef, position, source) => openMenu(position, source, threadRef)}
          />
        </SidebarGroup>
      ) : (
        <SidebarGroup>
          {conversations.length === 0 && settledCount === 0 && draftIds.length === 0 ? (
            <p className="px-3 py-1 text-muted-foreground text-sm">
              <T>No conversations yet.</T>
            </p>
          ) : null}
          <ul className="flex flex-col">
            <PromachosDraftRows
              draftIds={draftIds}
              routeDraftId={routeDraftId}
              routeDraftComposer={routeDraftComposer}
              terminalLabels={draftTerminalLabels}
              onOpen={closeSheet}
            />
            {groups.active.map((thread) => renderConversation(thread, "active"))}
          </ul>
          {(
            [
              [
                "snoozed",
                gt({ context: "sidebar section" })`Snoozed`,
                groups.snoozed,
                groups.snoozed.length,
              ],
              ["settled", gt({ context: "sidebar section" })`Settled`, shownSettled, settledCount],
            ] as const
          ).map(([group, label, parked, count]) =>
            count === 0 ? null : (
              <div key={group} className="px-1 pt-1">
                <CollapsibleSectionHeader
                  expanded={expanded[group]}
                  onClick={() => setExpanded({ ...expanded, [group]: !expanded[group] })}
                  accessory={<span className="font-normal tabular-nums">{count}</span>}
                >
                  {label}
                </CollapsibleSectionHeader>
                <ul className="-mx-1 flex flex-col">
                  {visibleSidebarShelfThreads(parked, expanded[group], routeThreadKey).map(
                    (thread) => renderConversation(thread, group),
                  )}
                </ul>
                {group === "settled" && expanded.settled && settledCount > shownSettled.length ? (
                  <button
                    type="button"
                    aria-disabled={olderSettled.loading}
                    onClick={() => {
                      if (olderSettled.loading) return;
                      olderSettled.retry();
                      // A failed page was counted when it was first asked for.
                      if (!olderSettled.failed)
                        setSettledVisibleCount(settledVisibleCount + SETTLED_PAGE_COUNT);
                    }}
                    className="flex h-9 w-full cursor-pointer items-center gap-2.5 rounded-md px-2 text-left text-sm text-muted-foreground hover:bg-accent/60 hover:text-foreground aria-disabled:cursor-default"
                  >
                    <ChevronDownIcon aria-hidden className="size-4 shrink-0" />
                    {olderSettled.loading
                      ? gt`Loading`
                      : olderSettled.failed
                        ? gt`Could not load older threads. Retry`
                        : gt`${plural({ count: Math.min(settledCount - shownSettled.length, SETTLED_PAGE_COUNT) }, { one: part`Show ${{ count: Math.min(settledCount - shownSettled.length, SETTLED_PAGE_COUNT) }} more`, other: part`Show ${{ count: Math.min(settledCount - shownSettled.length, SETTLED_PAGE_COUNT) }} more` })}`}
                  </button>
                ) : null}
              </div>
            ),
          )}
        </SidebarGroup>
      )}
    </SidebarContent>
  );
}

type ConversationGroup = "active" | "snoozed" | "settled";

const SETTLED_PAGE_COUNT = 25;

// Where the conversation stands, for rows that quote no message.
const PREVIEW: Record<ThreadListStatus, string | Msg> = {
  connecting: msg("Connecting"),
  reconnecting: msg("Reconnecting"),
  offline: msg("Offline"),
  approval: msg({ context: "Promachos conversation preview" })`Needs your approval`,
  input: msg({ context: "Promachos conversation preview" })`Waiting for your answer`,
  action: msg({ context: "Promachos conversation preview" })`Needs you to act`,
  request: msg({ context: "Promachos conversation preview" })`A request is waiting`,
  preparing: msg({ context: "Promachos conversation preview" })`Working…`,
  working: msg({ context: "Promachos conversation preview" })`Working…`,
  waiting: msg({ context: "Promachos conversation preview" })`Waiting`,
  failed: msg({ context: "Promachos conversation preview" })`Something went wrong`,
  limited: msg({ context: "Promachos conversation preview" })`Reached a usage limit`,
  ready: msg({ context: "Promachos conversation preview" })`Replied`,
};

// The row's dot by state: blue while he works, orange when it waits on the user or a limit, red
// when it failed, green for a reply not opened yet (`ready` draws it only then). Connection
// states have no dot; the row's text says them.
const DOT: Record<ThreadListStatus, string | null> = {
  connecting: null,
  reconnecting: null,
  offline: null,
  approval: "bg-warning",
  input: "bg-warning",
  action: "bg-warning",
  request: "bg-warning",
  preparing: "bg-info",
  working: "bg-info",
  waiting: "bg-warning",
  failed: "bg-destructive",
  limited: "bg-warning",
  ready: "bg-success",
};

/** Today's time of day, or the date for an older conversation. */
function rowTime(input: string, locale: string) {
  const at = new Date(input);
  if (Number.isNaN(at.getTime())) return "";
  return at.toDateString() === new Date().toDateString()
    ? at.toLocaleTimeString(locale, { hour: "numeric", minute: "2-digit" })
    : at.toLocaleDateString(locale, { month: "short", day: "numeric" });
}
