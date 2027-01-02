import { useStore } from "zustand";
import { createSearchHighlight } from "../sidebar/SidebarSearchResults";
/**
 * Search over the Promachos home's conversations, by title and message text. It is the Code
 * sidebar's search (its field, server search, ranking and result rows) scoped to the home, so
 * snoozed, settled and older settled conversations the list has not loaded are found too.
 */
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { searchThreadList } from "@t3tools/client-runtime/state/thread-list";
import {
  groupProjectIdsByEnvironment,
  nextShownOrder,
  threadSearchMatchKey,
  threadSearchSubject,
  type ShownOrder,
} from "@t3tools/client-runtime/state/thread-search";
import type { ScopedProjectRef, ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ContextMenuSource } from "@t3tools/contracts/ipc";
import { foldSearchQuery, rankMessageMatches } from "@t3tools/shared/paletteSearch";
import { useGT } from "gt-react";
import { useState, type KeyboardEvent } from "react";

import { useConnectedEnvironmentIds } from "../../state/environments";
import { useThreadSearch } from "../../state/queries";
import { findForMessageMatch, openThreadFindOnQuery } from "../chat/threadFindStore";
import { SidebarSearchResultRow } from "../sidebar/SidebarThreadRow";

const NO_PROVIDER_ENTRIES = new Map<string, never>();
const ignoreFileDrop = () => {};
/** Both sidebars stay mounted, so these ids must differ from the Code sidebar's. */
export const PROMACHOS_SEARCH_RESULT_ID_PREFIX = "promachos-search-result";
const resultId = (index: number) => `${PROMACHOS_SEARCH_RESULT_ID_PREFIX}-${index}`;
const matchKeyOf = (thread: EnvironmentThreadShell) =>
  threadSearchMatchKey({ environmentId: thread.environmentId, threadId: thread.id });
const threadKeyOf = (thread: EnvironmentThreadShell) =>
  scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));

export function usePromachosSearch(
  conversations: ReadonlyArray<EnvironmentThreadShell>,
  homeRefs: ReadonlyArray<ScopedProjectRef>,
  openThread: (threadRef: ScopedThreadRef) => void,
) {
  const [query, setQuery] = useState("");
  const [searchHighlight] = useState(createSearchHighlight);
  const highlightKey = useStore(searchHighlight, (state) => state.key);
  const setHighlightKey = (key: string | null) => searchHighlight.setState({ key });
  const isSearching = query.trim().length > 0;
  const environmentIds = useConnectedEnvironmentIds().filter((environmentId) =>
    homeRefs.some((ref) => ref.environmentId === environmentId),
  );
  const threadSearch = useThreadSearch(environmentIds, query, {
    projectIdsByEnvironment: groupProjectIdsByEnvironment(homeRefs),
  });

  // Ranked across environments and held in place while slower ones answer, as the Code sidebar does.
  const threadByMatchKey =
    threadSearch.matches.length === 0
      ? null
      : new Map(conversations.map((thread) => [matchKeyOf(thread), thread]));
  const rankedMatches =
    threadByMatchKey === null
      ? []
      : rankMessageMatches(
          threadSearch.matches,
          (match) => {
            const thread = threadByMatchKey.get(threadSearchMatchKey(match));
            return thread ? threadSearchSubject(thread, null) : undefined;
          },
          foldSearchQuery(query),
          // oxlint-disable-next-line react/purity -- Recency ranking samples the clock when the search matches change; the compiler recomputes it only then.
          Date.now(),
          { picks: false },
        );
  const matchByKey = new Map(rankedMatches.map((match) => [threadSearchMatchKey(match), match]));
  const [shownOrder, setShownOrder] = useState<ShownOrder | null>(null);
  const order = nextShownOrder(
    shownOrder,
    threadSearch.query,
    [...matchByKey.keys()],
    Number.POSITIVE_INFINITY,
  );
  if (order !== shownOrder) setShownOrder(order);
  const { results, contentMatches } = searchThreadList(
    conversations,
    query,
    new Map(order.keys.map((key) => [key, {}])),
  );
  // Only rows listed for their messages quote one, and open find on it.
  const messageMatchKeys = new Set(contentMatches.map(matchKeyOf));
  const messageMatchOf = (thread: EnvironmentThreadShell) => {
    const key = matchKeyOf(thread);
    return messageMatchKeys.has(key) ? (matchByKey.get(key) ?? null) : null;
  };
  const resultKeys = results.map(threadKeyOf);
  // The highlight follows its thread, so rows that arrive late do not move it under Enter.
  const activeIndex = Math.max(0, highlightKey === null ? 0 : resultKeys.indexOf(highlightKey));
  const highlight = (index: number) => setHighlightKey(resultKeys[index] ?? null);
  const clear = () => {
    setQuery("");
    setHighlightKey(null);
  };
  const select = (thread: EnvironmentThreadShell) => {
    const threadRef = scopeThreadRef(thread.environmentId, thread.id);
    const match = messageMatchOf(thread);
    openThread(threadRef);
    if (match) {
      openThreadFindOnQuery(
        scopedThreadKey(threadRef),
        findForMessageMatch(match, threadSearch.query),
      );
    }
  };
  const onKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (event.nativeEvent.isComposing || event.keyCode === 229) {
      if (event.key === "Escape") event.stopPropagation();
      return;
    }
    if (event.key === "Escape") {
      const hasQuery = query.length > 0;
      const isModified = event.metaKey || event.ctrlKey || event.altKey || event.shiftKey;
      // After a held Escape clears the field, its repeats must not close the sheet or page behind it.
      if (!hasQuery && (isModified || !event.repeat)) return;
      event.stopPropagation();
      if (isModified) return;
      event.preventDefault();
      if (!event.repeat) clear();
      return;
    }
    if (results.length === 0) return;
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      const step = event.key === "ArrowDown" ? 1 : -1;
      highlight((activeIndex + step + results.length) % results.length);
    } else if (event.key === "Enter") {
      event.preventDefault();
      const result = results[activeIndex];
      if (result) select(result);
    }
  };
  return {
    query,
    setQuery: (value: string) => {
      setQuery(value);
      setHighlightKey(null);
    },
    isSearching,
    results,
    activeIndex,
    searchHighlight,
    resultKeys,
    highlight,
    select,
    clear,
    onKeyDown,
    messageMatchOf,
    matchQuery: threadSearch.query,
    isPending: threadSearch.isPending,
    failed: threadSearch.failed,
  };
}

export function PromachosSearchResults({
  search,
  routeThreadKey,
  isSettled,
  onContextMenu,
}: {
  search: ReturnType<typeof usePromachosSearch>;
  routeThreadKey: string | null;
  isSettled: (thread: EnvironmentThreadShell) => boolean;
  onContextMenu: (
    threadRef: ScopedThreadRef,
    position: { x: number; y: number },
    source: ContextMenuSource,
  ) => void;
}) {
  const gt = useGT();
  if (search.results.length === 0) {
    return (
      <p role="status" className="px-2 py-6 text-center text-xs text-sidebar-muted-foreground">
        {search.isPending
          ? gt`Searching thread messages…`
          : search.failed
            ? gt`Couldn't search thread messages`
            : gt`No threads found`}
      </p>
    );
  }
  return (
    // No drag context: results do not drag here, and a default one would start a drag on press
    // and swallow the click that opens the result.
    <ul
      id={`${PROMACHOS_SEARCH_RESULT_ID_PREFIX}s`}
      role="listbox"
      aria-label={gt`Thread search results`}
      className="flex flex-col gap-px"
    >
      {search.results.map((thread, index) => {
        const threadKey = threadKeyOf(thread);
        return (
          <SidebarSearchResultRow
            key={threadKey}
            isSettled={isSettled(thread)}
            thread={thread}
            project={null}
            projectDisplayName={null}
            environmentLabel={null}
            environmentMachine="server"
            providerEntryByInstanceId={NO_PROVIDER_ENTRIES}
            isHighlighted={search.activeIndex === index}
            scrollIntoView={search.activeIndex === index}
            isRouteActive={routeThreadKey === threadKey}
            resultId={resultId(index)}
            resultIndex={index}
            searchMatch={search.messageMatchOf(thread)}
            searchQuery={search.query}
            searchMatchQuery={search.matchQuery}
            onHighlight={() => search.highlight(index)}
            onSelect={() => search.select(thread)}
            onContextMenu={onContextMenu}
            onFileDropThreads={ignoreFileDrop}
          />
        );
      })}
    </ul>
  );
}
