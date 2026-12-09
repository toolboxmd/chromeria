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
