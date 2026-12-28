import { createContext } from "react";

import { notifyClipboardWriteStart } from "./clipboardWriteObserver";
import { confirmCodeBlockCopy, runMessageCopy } from "./copyConfirmation.logic";
import { triggerCopyHaptic } from "./copyTextWithHaptic";

export { runMessageCopy };

/**
 * Fork: notifies the active screen (such as `ThreadFeed`) to display a transient "Copied"
 * confirmation toast after a copy action completes (toolboxmd/chromeria#1495).
 */
export const CopyConfirmationContext = createContext<(() => void) | null>(null);

/**
 * Handles `EnrichedMarkdownText`'s `onCopyPress` after native code writes the block to the
 * pasteboard: cancels any pending async clipboard write, triggers a light haptic tap, and shows
 * the screen's transient "Copied" toast when available.
 */
export function confirmNativeCodeBlockCopy(notifyCopied: (() => void) | null): void {
  confirmCodeBlockCopy({
    onWriteStart: notifyClipboardWriteStart,
    triggerHaptic: () => triggerCopyHaptic({ target: "code block" }),
    notifyCopied,
  });
}
