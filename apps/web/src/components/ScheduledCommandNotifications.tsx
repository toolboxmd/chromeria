import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import { getMessages, msg } from "gt-react";
import { CircleAlertIcon } from "lucide-react";

import { getClientSettings } from "../hooks/useSettings";
import {
  hasDesktopNotifications,
  hasNotificationSound,
  playNotificationSound,
} from "../threadNotifications";
import { toastManager } from "./ui/toast";

type ToastId = ReturnType<typeof toastManager.add>;

/**
 * Fork (toolboxmd/chromeria#174, from v1): presents alerts when scheduled shell commands in an
 * environment start failing, through the same preferences, sound, toast, desktop notification
 * and badge as thread alerts.
 */
export async function presentScheduledCommandFailures(
  environmentId: EnvironmentId,
  failing: ReadonlyArray<Pick<ScheduledTask, "id" | "title">>,
  {
    notificationMode,
    inAppNotificationsEnabled,
    open,
    onNotification,
    onToast,
  }: {
    notificationMode: ReturnType<typeof getClientSettings>["notificationMode"];
    inAppNotificationsEnabled: boolean;
    open: () => void;
    onNotification: (environmentId: EnvironmentId, notification: Notification) => void;
    onToast: (environmentId: EnvironmentId, toastId: ToastId) => void;
  },
) {
  if (failing.length === 0) return;
  const m = await getMessages();
  for (const task of failing) {
    const title = m(msg("Scheduled command failed"));
    if (hasNotificationSound(notificationMode)) {
      void playNotificationSound("input", () =>
        hasNotificationSound(getClientSettings().notificationMode),
      );
    }
    const focused = document.visibilityState === "visible" && document.hasFocus();
    if (inAppNotificationsEnabled && focused) {
      const toastId: ToastId = toastManager.add({
        type: "error",
        title,
        description: task.title,
        data: {
          hideCopyButton: true,
          leadingIcon: (
            <CircleAlertIcon aria-hidden className="size-4 text-destructive-foreground" />
          ),
        },
        actionProps: {
          children: m(msg("Open scheduled tasks")),
          onClick: () => {
            toastManager.close(toastId);
            open();
          },
        },
      });
      onToast(environmentId, toastId);
      continue;
    }
    if (
      !hasDesktopNotifications(notificationMode) ||
      focused ||
      typeof Notification === "undefined" ||
      Notification.permission !== "granted"
    )
      continue;
    try {
      const notification = new Notification(title, {
        body: task.title,
        tag: `${environmentId}:scheduled:${task.id}`,
        silent: true,
      });
      onNotification(environmentId, notification);
      notification.addEventListener("click", () => {
        notification.close();
        window.focus();
        open();
      });
    } catch {
      // Some browsers expose Notification but reject desktop presentation.
    }
  }
}
