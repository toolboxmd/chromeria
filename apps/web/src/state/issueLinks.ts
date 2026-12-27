import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  ISSUE_LINKS_WS_METHODS,
  type IssueKey,
  issueKeyString,
} from "@t3tools/contracts/issueLinks";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import { issueLinkChangesMatch } from "../components/issues/issueLinks.logic";
import { descendantThreads } from "../components/threadDescendants.logic";
import { connectionAtomRuntime } from "../connection/runtime";
import { environmentThreadShells } from "./threads";

/**
 * Stored Issue link changes on an environment, one batch per delivery: the atom keeps only the
 * latest value, so single changes arriving together would otherwise hide all but the last.
 */
const changes = createEnvironmentRpcSubscriptionAtomFamily(connectionAtomRuntime, {
  label: "environment-data:issue-links:changes",
  tag: ISSUE_LINKS_WS_METHODS.subscribeChanges,
  transform: Stream.chunks,
});

/**
 * A refresh signal that moves only for batches naming its thread or Issues, so a link change refreshes the
 * thread and Issue rows it names rather than every mounted query on the environment.
 */
const changeSignal = Atom.family((key: string) => {
  const { environmentId, threadId, issues, descendants } = JSON.parse(key) as {
    readonly environmentId: EnvironmentId;
    readonly threadId: string | null;
    readonly issues: ReadonlyArray<string>;
    readonly descendants: boolean;
  };
  return Atom.make((get) => {
    const previous = Option.getOrElse(get.self<number>(), () => 0);
    const batch = AsyncResult.value(get(changes({ environmentId, input: {} })));
    // Child threads are read only when a batch names none of the rest, and without subscribing:
    // shells change on every thread event, links only on these batches.
    const descendantIds = () =>
      new Set<string>(
        threadId === null
          ? []
          : descendantThreads(
              get
                .once(environmentThreadShells.threadShellsAtom)
                .filter((shell) => shell.environmentId === environmentId),
              threadId,
            ).map((shell) => shell.id),
      );
    return Option.isSome(batch) &&
      issueLinkChangesMatch(batch.value, {
        threadId,
        issues,
        ...(descendants ? { descendants: descendantIds } : {}),
      })
      ? previous + 1
      : previous;
  }).pipe(Atom.withLabel(`issue-links:change-signal:${key}`));
});

const signalFor = (
  environmentId: EnvironmentId,
  threadId: string | null,
  issues: ReadonlyArray<IssueKey>,
  descendants = false,
) =>
  changeSignal(
    JSON.stringify({
      environmentId,
      threadId,
      issues: issues.map(issueKeyString).toSorted(),
      descendants,
    }),
  );

export const issueLinkEnvironment = {
  forThread: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "environment-data:issue-links:for-thread",
    tag: ISSUE_LINKS_WS_METHODS.forThread,
    staleTimeMs: 0,
    refreshTrigger: ({ environmentId, input }) =>
      signalFor(environmentId, input.threadId, [], input.includeDescendants === true),
  }),
  /** Threads for a page of Issues in one read; Issue rows and computed status use this. */
  threadsForIssues: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "environment-data:issue-links:threads-for-issues",
    tag: ISSUE_LINKS_WS_METHODS.threadsForIssues,
    staleTimeMs: 30_000,
    // Derived branch and PR links have no stored-link push while this list stays mounted.
    refreshIntervalMs: 30_000,
    refreshTrigger: ({ environmentId, input }) => signalFor(environmentId, null, input.issues),
  }),
  link: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-data:issue-links:link",
    tag: ISSUE_LINKS_WS_METHODS.link,
  }),
  unlink: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-data:issue-links:unlink",
    tag: ISSUE_LINKS_WS_METHODS.unlink,
  }),
};
