import {
  DEFAULT_THREAD_ROW_PERMISSIONS,
  type ThreadRowPermissions,
} from "../../state/thread-row-permissions";

/**
 * Whether a Promachos conversation row swipes. Its actions are settle, snooze and their undo,
 * which queue until the host answers, so the row follows the thread list: only the host
 * answering without the operate scope removes them, not a session that is still unanswered.
 */
export function promachosConversationSwipes(input: {
  /** The row's environment in `threadRowPermissionsAtom`; absent until it is listed. */
  readonly permissions: ThreadRowPermissions | undefined;
  /** False until the thread's server has sent its config. */
  readonly supported: boolean;
}): boolean {
  const { canOperateThread, triageOnly } = input.permissions ?? DEFAULT_THREAD_ROW_PERMISSIONS;
  return input.supported && (canOperateThread || triageOnly);
}

/**
 * Reset key for a Promachos conversation swipe row: changes when the row's thread, group, or list
 * navigation reset generation changes, closing any open swipe actions cleanly.
 */
export function promachosConversationSwipeResetKey(input: {
  readonly environmentId: string;
  readonly threadId: string;
  readonly group: "active" | "snoozed" | "settled";
  readonly resetGeneration: number;
}): string {
  return `${input.environmentId}:${input.threadId}:${input.group}:${input.resetGeneration}`;
}

/**
 * Whether leaving or returning to the Promachos conversation list should bump its swipe reset
 * generation so no swiped-open row survives navigation.
 */
export function shouldResetPromachosSwipesOnFocusChange(
  wasFocused: boolean,
  isFocused: boolean,
): boolean {
  return wasFocused !== isFocused;
}
