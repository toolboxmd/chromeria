import { Dialog as CommandDialogPrimitive } from "@base-ui/react/dialog";
import { lazy, Suspense, useEffect, useRef, useState, type ReactNode } from "react";

import {
  dispatchCommandPalette,
  useCommandPaletteMount,
  useCommandPaletteStore,
} from "../commandPaletteStore";
import { ComposerHandleContext } from "../composerHandleContext";
import { preloadChunk, trackRequiredChunkLoad } from "../lib/chunkReloadGuard";
import type { ChatComposerHandle } from "./chat/ChatComposer";
import { ThreadContextDragGhost } from "./chat/ThreadContextDragGhost";

const loadCommandPaletteOverlay = () =>
  import("./CommandPalette").then((module) => ({ default: module.CommandPaletteOverlay }));

const LazyCommandPaletteOverlay = lazy(() => trackRequiredChunkLoad(loadCommandPaletteOverlay));

/**
 * Shell host for the command palette: keeps shortcut registration, composer handle context,
 * drag ghost, and the outer Base UI Dialog root eager (preserving nested-dialog semantics for
 * app-shell Sheets and Escape handling before the chunk resolves) while deferring the palette
 * dialog body, settings search index, and LegendList bundle until idle or first open.
 */
export function LazyCommandPalette({ children }: { readonly children: ReactNode }) {
  useCommandPaletteMount();
  const open = useCommandPaletteStore((state) => state.open);
  const [everOpened, setEverOpened] = useState(open);
  if (open && !everOpened) setEverOpened(true);
  const composerHandleRef = useRef<ChatComposerHandle | null>(null);
  const submenuEscapeRef = useRef<(() => boolean) | null>(null);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Warm the palette chunk once the main thread is idle so first Cmd+K does not drop keystrokes while loading.
  useEffect(() => {
    if (typeof window.requestIdleCallback === "function") {
      const id = window.requestIdleCallback(() => preloadChunk(loadCommandPaletteOverlay));
      return () => window.cancelIdleCallback(id);
    }
    const timer = window.setTimeout(() => preloadChunk(loadCommandPaletteOverlay), 2_000);
    return () => window.clearTimeout(timer);
  }, []);

  return (
    <ComposerHandleContext value={composerHandleRef}>
      <ThreadContextDragGhost />
      <CommandDialogPrimitive.Root
        open={open}
        onOpenChange={(nextOpen, eventDetails) => {
          // Held Escape emits repeat keydowns; only a fresh press should step back or close.
          if (!nextOpen && eventDetails.reason === "escape-key" && eventDetails.event.repeat) {
            eventDetails.cancel();
            return;
          }
          const mode = useCommandPaletteStore.getState().mode;
          if (!nextOpen && eventDetails.reason === "escape-key" && mode !== "command") {
            eventDetails.cancel();
            dispatchCommandPalette({ _tag: "BackToCommand" });
            return;
          }
          if (
            !nextOpen &&
            eventDetails.reason === "escape-key" &&
            mode === "command" &&
            submenuEscapeRef.current?.()
          ) {
            eventDetails.cancel();
            return;
          }
          dispatchCommandPalette({ _tag: "SetOpen", open: nextOpen });
        }}
      >
        <div className="contents" inert={open}>
          {children}
        </div>
        {everOpened ? (
          <Suspense fallback={null}>
            <LazyCommandPaletteOverlay submenuEscapeRef={submenuEscapeRef} />
          </Suspense>
        ) : null}
      </CommandDialogPrimitive.Root>
    </ComposerHandleContext>
  );
}
