import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as Atom from "effect/reactivity/Atom";

import { issueLinkEnvironment } from "~/state/issueLinks";
import { createMergedEnvironmentQuery } from "~/state/pullRequests";
import { environmentThreadShells } from "~/state/threads";
import {
  issueThreadTargets,
  mergeIssueRowThreads,
  waitingThreadKeysOf,
  waitingThreadsOf,
  workingThreadKeysOf,
} from "./issueStatus.logic";

const useThreadsForIssuesQuery = createMergedEnvironmentQuery(
  "web-issues:threads-for-issues",
  issueLinkEnvironment.threadsForIssues,
);

/** Shells change on every thread event; this string changes only when who is working does. */
const workingThreadKeysAtom = Atom.make((get) =>
  workingThreadKeysOf(get(environmentThreadShells.threadShellsAtom)),
).pipe(Atom.withLabel("web-issues:working-thread-keys"));

/** Likewise for who waits on the user: a pending approval or question, on any connected server. */
const waitingThreadKeysAtom = Atom.make((get) =>
  waitingThreadKeysOf(get(environmentThreadShells.threadShellsAtom)),
).pipe(Atom.withLabel("web-issues:waiting-thread-keys"));

/**
 * The loaded rows' linked threads, read in batches from every server that keeps Issue links, and
 * which threads work now or wait on the user. All feed the row's group; no GitHub read happens here.
 */
export function useIssueRowThreads(
  entries: Parameters<typeof issueThreadTargets>[0],
  linkEnvironments: ReadonlySet<EnvironmentId>,
) {
  const targets = issueThreadTargets(entries, linkEnvironments);
  const query = useThreadsForIssuesQuery(targets);
  const threadsByIssue = mergeIssueRowThreads(query.values);
  const workingKey = useAtomValue(workingThreadKeysAtom);
  const working = new Set(workingKey.length === 0 ? [] : workingKey.split("\n"));
  const waiting = waitingThreadsOf(useAtomValue(waitingThreadKeysAtom));
  return {
    threadsByIssue,
    working,
    waiting,
    /** A batch has yet to answer for the first time, so some rows still lack their threads. */
    loading: query.isPending && query.values.length < targets.length,
    // The first server that could not answer, so a view can say whose threads it is missing.
    error: query.error?.message ?? null,
    failedEnvironmentId: query.error?.environmentId ?? null,
    /** Reads the failed batches again. */
    retry: query.retry,
  };
}
