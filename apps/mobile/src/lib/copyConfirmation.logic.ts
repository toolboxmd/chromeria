/**
 * Coordinates confirmation after native code writes a fenced code block to the pasteboard:
 * cancels pending async clipboard writes, triggers haptic feedback, and notifies the host toast.
 */
export function confirmCodeBlockCopy(deps: {
  readonly onWriteStart: () => void;
  readonly triggerHaptic: () => Promise<void>;
  readonly notifyCopied: (() => void) | null;
}): void {
  deps.onWriteStart();
  void deps.triggerHaptic();
  deps.notifyCopied?.();
}

/**
 * Runs a message or code-block copy action and invokes `onCopied` (for icon checkmark and screen
 * toast) only when the clipboard write succeeds.
 */
export async function runMessageCopy(params: {
  readonly text: string;
  readonly onBeforeCopy?: (() => void) | undefined;
  readonly tryCopy: (text: string) => Promise<boolean>;
  readonly onCopied: () => void;
  readonly onFailed: () => void;
}): Promise<boolean> {
  params.onBeforeCopy?.();
  if (!(await params.tryCopy(params.text))) {
    params.onFailed();
    return false;
  }
  params.onCopied();
  return true;
}
