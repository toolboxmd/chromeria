import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { useEffect, useRef } from "react";

import { useThreadShell } from "~/state/entities";
import { issueLinkEnvironment } from "~/state/issueLinks";
import { useEnvironmentQuery } from "~/state/query";
import { useDescendantThreadShells } from "~/state/threadDescendants";
import { threadIssueLinksDerivationKey } from "./issueLinks.logic";

/**
 * A server thread's Issue links, with those its child threads hold. Only the links panel calls
 * this, so a thread view that does not show them reads nothing. Stored links refresh on the
 * server's change push; derived ones follow the thread's and descendants' branches and pull
 * requests, which the thread shells already stream, so a change there rereads while mounted.
 */
export function useThreadIssueLinks(threadRef: ScopedThreadRef | null) {
  const thread = useThreadShell(threadRef);
  const descendants = useDescendantThreadShells(threadRef);
  const query = useEnvironmentQuery(
    threadRef === null
      ? null
      : issueLinkEnvironment.forThread({
          environmentId: threadRef.environmentId,
          input: { threadId: threadRef.threadId, includeDescendants: true },
        }),
  );
  const threadKey = threadRef === null ? null : `${threadRef.environmentId}:${threadRef.threadId}`;
  const derivationKey = threadIssueLinksDerivationKey(thread, descendants);
  const lastDerivation = useRef<{ threadKey: string | null; key: string | null }>({
    threadKey,
    key: derivationKey,
  });
  const { refresh } = query;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Invalidate the RPC read when derived issue link inputs change while mounted.
  useEffect(() => {
    if (lastDerivation.current.threadKey !== threadKey) {
      lastDerivation.current = { threadKey, key: derivationKey };
      return;
    }
    if (lastDerivation.current.key === derivationKey) return;
    lastDerivation.current = { threadKey, key: derivationKey };
    refresh();
  }, [derivationKey, refresh, threadKey]);
  return { links: query.data?.links ?? [], error: query.error };
}
