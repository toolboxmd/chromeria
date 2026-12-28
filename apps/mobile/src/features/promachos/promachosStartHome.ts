import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";

/**
 * The home a new Promachos conversation starts in: prefers a connected environment so the composer
 * opens ready to send rather than queued on an offline cached machine.
 */
export function selectPromachosStartHome(
  homes: ReadonlyArray<ScopedProjectRef>,
  connectedEnvironmentIds: ReadonlyArray<EnvironmentId>,
): ScopedProjectRef | null {
  const connected = new Set(connectedEnvironmentIds);
  return homes.find((home) => connected.has(home.environmentId)) ?? homes[0] ?? null;
}

/**
 * Resolves Promachos presentation for a draft screen so it stays strictly aligned with the
 * creation payload: only a draft whose resolved project is currently in Promachos home renders as
 * a Promachos conversation, while a fresh `promachos: "1"` route still switching onto its initial
 * home project (before its draft has been created) waits instead of flashing a fallback project.
 */
export function resolvePromachosDraftPresentation(input: {
  readonly promachosModels: ReadonlyArray<unknown> | null;
  readonly promachosDraftRoute: boolean;
  readonly draftId: string | undefined;
  readonly initialProjectApplied: boolean;
  readonly requestedInitialProjectAvailable: boolean;
  readonly selectedProject: ScopedProjectRef | null;
  readonly initialProjectRef:
    | { readonly environmentId?: string; readonly projectId?: string }
    | undefined;
}): {
  readonly promachos: boolean;
  readonly awaitingInitialProject: boolean;
} {
  const awaitingInitialProject =
    input.promachosDraftRoute &&
    !input.draftId &&
    !input.initialProjectApplied &&
    input.requestedInitialProjectAvailable &&
    input.selectedProject !== null &&
    (input.selectedProject.environmentId !== input.initialProjectRef?.environmentId ||
      input.selectedProject.projectId !== input.initialProjectRef?.projectId);
  return {
    promachos: input.promachosModels !== null,
    awaitingInitialProject,
  };
}
