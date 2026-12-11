import { useAtomValue } from "@effect/atom-react";
import type { ScopedThreadRef } from "@t3tools/contracts";
import type { ThreadStructure } from "@t3tools/client-runtime/state/shell";
import {
  promachosJobLabel,
  promachosJobsTitle,
  type PromachosJob,
} from "@t3tools/client-runtime/promachos/jobs";
import { Atom } from "effect/reactivity";

import { environmentThreadDetails } from "../../state/threads";
import type { ThreadStatusLineModel } from "../threads/thread-context-divider";

const NO_THREAD_ATOM = Atom.make(null).pipe(Atom.withLabel("mobile-promachos-thread:none"));

/** The thread's structure for its live line and failure lines; null outside a Promachos chat. */
export function usePromachosThreadStructure(
  ref: ScopedThreadRef | null,
  promachos: boolean,
): ThreadStructure | null {
  return (
    useAtomValue(
      promachos && ref !== null ? environmentThreadDetails.quietThreadAtom(ref) : NO_THREAD_ATOM,
    )?.projection ?? null
  );
}

/**
 * The live line, "Working on N things" with each job's newest status line, in the slot of the
 * background-work line; null at zero.
 */
export function promachosLiveLineModel(
  jobs: ReadonlyArray<PromachosJob>,
  controls: Pick<ThreadStatusLineModel, "onOpen" | "action">,
  resolve?: Parameters<typeof promachosJobsTitle>[1],
): ThreadStatusLineModel | null {
  if (jobs.length === 0) return null;
  const title = promachosJobsTitle(jobs.length, resolve);
  const labels = jobs.map((job) => promachosJobLabel(job, resolve)).join(" · ");
  return {
    key: "background",
    icon: "circle.dashed",
    label: `${title} · ${labels}`,
    accessibilityLabel: `${title}: ${labels}`,
    ...controls,
  };
}
