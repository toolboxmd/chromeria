import { Link } from "@tanstack/react-router";
import { T, useGT } from "gt-react";
import { SquarePenIcon, XIcon } from "lucide-react";
import { useShallow } from "zustand/react/shallow";

import {
  useComposerDraftStore,
  type ComposerThreadDraftState,
  type DraftId,
} from "../../composerDraftStore";
import { discardComposerDraft } from "../../lib/discardComposerDraft";
import { usePendingKeyOwners } from "../chat/pendingKeys";
import { buildDraftThreadRouteParams } from "../../threadRoutes";
import { draftTerminalLabel, useDraftRowPreview } from "../sidebar/SidebarDraftBlock";

function PromachosDraftRow({
  draftId,
  composer,
  fallbackLabel,
  isActive,
  onOpen,
}: {
  draftId: DraftId;
  composer: ComposerThreadDraftState | null;
  fallbackLabel: string | null;
  isActive: boolean;
  onOpen: () => void;
}) {
  const gt = useGT();
  const preview = useDraftRowPreview(composer, fallbackLabel);
  return (
    <li className="group/draft relative">
      <Link
        to="/draft/$draftId"
        params={buildDraftThreadRouteParams(draftId)}
        aria-current={isActive ? "page" : undefined}
        aria-label={gt`${{ preview }}, unsent draft`}
        onClick={onOpen}
        className="flex h-18 items-center px-3 hover:bg-accent/60 focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring aria-[current=page]:bg-accent"
      >
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="flex items-center gap-1.5 font-medium text-base text-foreground">
            <SquarePenIcon aria-hidden className="size-4 shrink-0 text-warning" />
            <T context="an unsent message in a conversation list">Draft</T>
          </span>
          <span className="min-w-0 truncate pe-8 text-muted-foreground text-sm">{preview}</span>
        </span>
      </Link>
      <button
        type="button"
        aria-label={gt`Discard draft`}
        onClick={() => discardComposerDraft(draftId)}
        className="absolute end-3 top-1/2 inline-flex size-7 -translate-y-1/2 cursor-pointer items-center justify-center rounded-full text-muted-foreground opacity-0 hover:bg-accent hover:text-foreground focus-visible:opacity-100 focus-visible:outline-hidden focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring group-hover/draft:opacity-100 pointer-coarse:opacity-100"
      >
        <XIcon className="size-4" />
      </button>
    </li>
  );
}

/** The home's unsent drafts, above its conversations: open one to resume it, or discard it. */
export function PromachosDraftRows({
  draftIds,
  routeDraftId,
  routeDraftComposer,
  terminalLabels,
  onOpen,
}: {
  draftIds: readonly DraftId[];
  routeDraftId: string | null;
  /** The open draft's content as it was on arrival, so its row stays while it is edited. */
  routeDraftComposer: ComposerThreadDraftState | null;
  terminalLabels: ReadonlyMap<string, string>;
  onOpen: () => void;
}) {
  const gt = useGT();
  const pendingOwners = usePendingKeyOwners();
  const sessions = useComposerDraftStore((store) => store.draftThreadsByThreadKey);
  const composers = useComposerDraftStore(
    useShallow((store) =>
      Object.fromEntries(draftIds.map((draftId) => [draftId, store.draftsByThreadKey[draftId]])),
    ),
  );
  return draftIds.map((draftId) => {
    const session = sessions[draftId];
    if (!session) return null;
    return (
      <PromachosDraftRow
        key={draftId}
        draftId={draftId}
        composer={
          (draftId === routeDraftId ? routeDraftComposer : null) ?? composers[draftId] ?? null
        }
        fallbackLabel={
          draftTerminalLabel(session, terminalLabels) ??
          (pendingOwners.has(draftId) ? gt`API key` : null)
        }
        isActive={draftId === routeDraftId}
        onOpen={onOpen}
      />
    );
  });
}
