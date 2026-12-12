const EMPTY_CONFIRMED_ROOTS: ReadonlySet<string> = new Set();

/**
 * Roots whose git identity is settled. An authoritative snapshot confirms only a non-null
 * identity. A null there is still waiting on enrichment. An enrichment frame confirms the
 * roots it lists, including a resolved null. `fill` adds identities that arrived on a delta
 * without forgetting a null enrichment already confirmed.
 */
export function nextConfirmedRepositoryIdentityRoots(
  previous: ReadonlySet<string> | undefined,
  projects: ReadonlyArray<{
    readonly workspaceRoot: string;
    readonly repositoryIdentity?: unknown;
  }>,
  mode:
    | { readonly kind: "authoritative" }
    | { readonly kind: "fill" }
    | { readonly kind: "resolved"; readonly roots: ReadonlyArray<string> },
): ReadonlySet<string> {
  const prior = previous ?? EMPTY_CONFIRMED_ROOTS;
  const next = new Set(prior);
  if (mode.kind === "resolved") {
    for (const root of mode.roots) next.add(root);
  } else {
    const present = new Set(projects.map((project) => project.workspaceRoot));
    if (mode.kind === "authoritative") {
      for (const root of next) {
        if (!present.has(root)) next.delete(root);
      }
      for (const project of projects) {
        if (project.repositoryIdentity != null) next.add(project.workspaceRoot);
        else next.delete(project.workspaceRoot);
      }
    } else {
      for (const root of next) {
        if (!present.has(root)) next.delete(root);
      }
      for (const project of projects) {
        if (project.repositoryIdentity != null) next.add(project.workspaceRoot);
      }
    }
  }
  if (next.size === prior.size && [...next].every((root) => prior.has(root))) return prior;
  return next;
}
