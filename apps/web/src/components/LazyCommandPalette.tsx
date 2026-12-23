import { lazy, Suspense, useRef, useState, type ReactNode } from "react";

import { useCommandPaletteMount, useCommandPaletteStore } from "../commandPaletteStore";
import { ComposerHandleContext } from "../composerHandleContext";
import type { ChatComposerHandle } from "./chat/ChatComposer";
import { ThreadContextDragGhost } from "./chat/ThreadContextDragGhost";

const LazyCommandPaletteOverlay = lazy(() =>
  import("./CommandPalette").then((module) => ({ default: module.CommandPaletteOverlay })),
);

/**
 * Shell host for the command palette: keeps shortcut registration, composer handle context, and
 * drag ghost eager while deferring the 3,800-line palette dialog, settings search index, and
 * LegendList bundle until the user opens the palette.
 */
export function LazyCommandPalette({ children }: { readonly children: ReactNode }) {
  useCommandPaletteMount();
  const open = useCommandPaletteStore((state) => state.open);
  const [everOpened, setEverOpened] = useState(open);
  if (open && !everOpened) setEverOpened(true);
  const composerHandleRef = useRef<ChatComposerHandle | null>(null);

  return (
    <ComposerHandleContext value={composerHandleRef}>
      <ThreadContextDragGhost />
      <div className="contents" inert={open}>
        {children}
      </div>
      {everOpened ? (
        <Suspense fallback={null}>
          <LazyCommandPaletteOverlay />
        </Suspense>
      ) : null}
    </ComposerHandleContext>
  );
}
