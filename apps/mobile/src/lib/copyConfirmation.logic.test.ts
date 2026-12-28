import { describe, expect, it, vi } from "vite-plus/test";

import { subscribeClipboardWriteStart, notifyClipboardWriteStart } from "./clipboardWriteObserver";
import { confirmCodeBlockCopy, runMessageCopy } from "./copyConfirmation.logic";

describe("copyConfirmation.logic", () => {
  it("notifies clipboard observers, triggers haptic, and invokes the toast callback on code block copy", () => {
    const events: string[] = [];
    const unsubscribe = subscribeClipboardWriteStart(() => {
      events.push("clipboard-write-start");
    });
    const triggerHaptic = vi.fn(async () => {
      events.push("haptic");
    });
    const notifyCopied = vi.fn(() => {
      events.push("notify-copied");
    });

    try {
      confirmCodeBlockCopy({
        onWriteStart: notifyClipboardWriteStart,
        triggerHaptic,
        notifyCopied,
      });
      expect(triggerHaptic).toHaveBeenCalledTimes(1);
      expect(notifyCopied).toHaveBeenCalledTimes(1);
      expect(events).toEqual(["clipboard-write-start", "haptic", "notify-copied"]);
    } finally {
      unsubscribe();
    }
  });

  it("runs safely when no CopyConfirmationContext provider is present", () => {
    const onWriteStart = vi.fn();
    const triggerHaptic = vi.fn(async () => undefined);

    confirmCodeBlockCopy({
      onWriteStart,
      triggerHaptic,
      notifyCopied: null,
    });

    expect(onWriteStart).toHaveBeenCalledTimes(1);
    expect(triggerHaptic).toHaveBeenCalledTimes(1);
  });

  it("invokes onCopied after a successful message or code block copy", async () => {
    const events: string[] = [];
    const onFailed = vi.fn();

    const copied = await runMessageCopy({
      text: "Hello world",
      onBeforeCopy: () => events.push("before"),
      tryCopy: async (text) => {
        events.push(`copy:${text}`);
        return true;
      },
      onCopied: () => events.push("copied"),
      onFailed,
    });

    expect(copied).toBe(true);
    expect(events).toEqual(["before", "copy:Hello world", "copied"]);
    expect(onFailed).not.toHaveBeenCalled();
  });

  it("invokes onFailed and skips onCopied when copy fails", async () => {
    const onCopied = vi.fn();
    const onFailed = vi.fn();

    const copied = await runMessageCopy({
      text: "Hello world",
      tryCopy: async () => false,
      onCopied,
      onFailed,
    });

    expect(copied).toBe(false);
    expect(onFailed).toHaveBeenCalledTimes(1);
    expect(onCopied).not.toHaveBeenCalled();
  });
});
