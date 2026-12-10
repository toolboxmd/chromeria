import {
  DEFAULT_THREAD_ROW_PERMISSIONS,
  type ThreadRowPermissions,
} from "../../state/thread-row-permissions";
import { resolveThreadListV2SwipeActions } from "../threads/threadListV2";

export interface PromachosSwipeSides {
  /** Action revealed on the left tray by a right swipe, or null when unavailable. */
  readonly left: "snooze" | null;
  /** Primary action revealed on the right tray by a left swipe; a full left swipe runs it. */
  readonly right: "settle" | "unsnooze" | "unsettle";
}

/**
 * Maps a Promachos conversation row's group and snoozability to its left (right-swipe) and
 * right (left-swipe) trays: Snooze alone on the left where snoozable, primary action alone on the right.
 */
export function resolvePromachosSwipeSides(input: {
  readonly group: "active" | "snoozed" | "settled";
  readonly snoozable: boolean;
}): PromachosSwipeSides {
  const swipe = resolveThreadListV2SwipeActions({
    variant: input.group === "settled" ? "slim" : "card",
    settlementSupported: true,
    snoozeSupported: true,
    snoozable: input.snoozable,
    snoozed: input.group === "snoozed",
  });
  return {
    left: swipe.secondary === "snooze" ? "snooze" : null,
    right:
      swipe.primary === "unsnooze"
        ? "unsnooze"
        : swipe.primary === "unsettle"
          ? "unsettle"
          : "settle",
  };
}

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
