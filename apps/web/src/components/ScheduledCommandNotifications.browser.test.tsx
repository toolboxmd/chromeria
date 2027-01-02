import type { ClientSettings } from "@t3tools/contracts/settings";
import { EnvironmentId, ScheduledTaskId } from "@t3tools/contracts/baseSchemas";

import { describe, expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({
  mode: "off" as ClientSettings["notificationMode"],
  inApp: true,
  focused: true,
  visible: "visible",
  add: vi.fn(
    (_toast: { title: string; description: string; actionProps: { onClick: () => void } }) =>
      "toast-1",
  ),
  close: vi.fn(),
  open: vi.fn(),
  sound: vi.fn(),
  notification: vi.fn(function (_title: string, options: NotificationOptions) {
    return Object.assign(new EventTarget(), { tag: options.tag, close: vi.fn() });
  }),
}));

vi.mock("../hooks/useSettings", () => ({
  getClientSettings: () => ({ notificationMode: state.mode }),
}));
vi.mock("../threadNotifications", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../threadNotifications")>()),
  playNotificationSound: state.sound,
}));
vi.mock("./ui/toast", () => ({ toastManager: { add: state.add, close: state.close } }));

import { presentScheduledCommandFailures } from "./ScheduledCommandNotifications";

const environmentId = EnvironmentId.make("env-1");
const onNotification = vi.fn();
const failingTask = { id: ScheduledTaskId.make("task-backup"), title: "Nightly backup" };

describe("scheduled command notifications", () => {
  it("alerts in the app with sound and opens scheduled tasks when focused", async () => {
    using _cleanup = {
      [Symbol.dispose]: () => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
      },
    };

    vi.clearAllMocks();
    Object.assign(state, {
      mode: "sound",
      inApp: true,
      focused: true,
      visible: "visible",
    });
    vi.spyOn(window, "focus").mockImplementation(() => {});
    vi.spyOn(document, "visibilityState", "get").mockImplementation(
      () => state.visible as DocumentVisibilityState,
    );
    vi.spyOn(document, "hasFocus").mockImplementation(() => state.focused);
    vi.stubGlobal("Notification", Object.assign(state.notification, { permission: "granted" }));

    await presentScheduledCommandFailures(environmentId, [], {
      notificationMode: state.mode,
      inAppNotificationsEnabled: state.inApp,
      open: state.open,
      onNotification,
      onToast: vi.fn(),
    });
    expect(state.add).not.toHaveBeenCalled();

    await presentScheduledCommandFailures(environmentId, [failingTask], {
      notificationMode: state.mode,
      inAppNotificationsEnabled: state.inApp,
      open: state.open,
      onNotification,
      onToast: vi.fn(),
    });
    expect(state.add).toHaveBeenCalledTimes(1);
    expect(state.sound).toHaveBeenCalledTimes(1);
    expect(state.notification).not.toHaveBeenCalled();
    const toast = state.add.mock.calls[0]?.[0];
    expect(toast?.title).toBe("Scheduled command failed");
    expect(toast?.description).toBe("Nightly backup");
    toast?.actionProps.onClick();
    expect(state.close).toHaveBeenCalledWith("toast-1");
    expect(state.open).toHaveBeenCalledTimes(1);
  });

  it("shows a desktop notification in the background and hands it to the badge count", async () => {
    using _cleanup = {
      [Symbol.dispose]: () => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
      },
    };

    vi.clearAllMocks();
    Object.assign(state, {
      mode: "notifications",
      inApp: true,
      focused: false,
      visible: "hidden",
    });
    vi.spyOn(window, "focus").mockImplementation(() => {});
    vi.spyOn(document, "visibilityState", "get").mockImplementation(
      () => state.visible as DocumentVisibilityState,
    );
    vi.spyOn(document, "hasFocus").mockImplementation(() => state.focused);
    vi.stubGlobal("Notification", Object.assign(state.notification, { permission: "granted" }));

    await presentScheduledCommandFailures(environmentId, [failingTask], {
      notificationMode: state.mode,
      inAppNotificationsEnabled: state.inApp,
      open: state.open,
      onNotification,
      onToast: vi.fn(),
    });
    expect(state.add).not.toHaveBeenCalled();
    expect(state.notification).toHaveBeenCalledTimes(1);
    expect(state.notification).toHaveBeenCalledWith("Scheduled command failed", {
      body: "Nightly backup",
      tag: "env-1:scheduled:task-backup",
      silent: true,
    });
    expect(onNotification).toHaveBeenCalledTimes(1);
    const [notifiedEnvironment, notification] = onNotification.mock.calls[0]!;
    expect(notifiedEnvironment).toBe(environmentId);
    expect(notification.tag).toBe("env-1:scheduled:task-backup");
    notification.dispatchEvent(new Event("click"));
    expect(notification.close).toHaveBeenCalled();
    expect(state.open).toHaveBeenCalledTimes(1);
  });
});
