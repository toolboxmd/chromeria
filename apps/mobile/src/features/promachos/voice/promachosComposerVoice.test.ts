import type { VoiceCallReceipt } from "@t3tools/contracts/promachosVoice";
import { describe, expect, it } from "vite-plus/test";

import { resolvePromachosVoiceCallButtonState } from "./promachosComposerVoice";
import { formatVoiceCallDuration, formatVoiceReceiptLabel } from "./promachosVoiceOptions";

describe("resolvePromachosVoiceCallButtonState", () => {
  const base = {
    promachos: true,
    hasText: false,
    hasAttachments: false,
    showStopAction: false,
    showResumeAction: false,
    canOperateThread: true,
    connectionState: "connected" as const,
    geminiCredential: "••••••",
    isCallActive: false,
  };

  it("shows an enabled call button in Promachos mode when composer is empty and ready", () => {
    expect(resolvePromachosVoiceCallButtonState(base)).toEqual({
      visible: true,
      disabled: false,
      reason: null,
    });
  });

  it("never shows the call button in Code mode or when text/attachments are present", () => {
    expect(resolvePromachosVoiceCallButtonState({ ...base, promachos: false }).visible).toBe(false);
    expect(resolvePromachosVoiceCallButtonState({ ...base, hasText: true }).visible).toBe(false);
    expect(resolvePromachosVoiceCallButtonState({ ...base, hasAttachments: true }).visible).toBe(
      false,
    );
    expect(resolvePromachosVoiceCallButtonState({ ...base, showStopAction: true }).visible).toBe(
      false,
    );
  });

  it("keeps the call button visible but disabled with explicit reasons when missing key, disconnected, read-only, or active", () => {
    expect(resolvePromachosVoiceCallButtonState({ ...base, geminiCredential: "" })).toEqual({
      visible: true,
      disabled: true,
      reason: "missing_api_key",
    });
    expect(
      resolvePromachosVoiceCallButtonState({ ...base, connectionState: "reconnecting" }),
    ).toEqual({
      visible: true,
      disabled: true,
      reason: "disconnected",
    });
    expect(resolvePromachosVoiceCallButtonState({ ...base, canOperateThread: false })).toEqual({
      visible: true,
      disabled: true,
      reason: "read_only",
    });
    expect(resolvePromachosVoiceCallButtonState({ ...base, isCallActive: true })).toEqual({
      visible: true,
      disabled: true,
      reason: "call_active",
    });
  });
});

describe("voice call receipt formatting", () => {
  it("formats <title> · MM:SS and uses localized fallback when title is empty", () => {
    expect(formatVoiceCallDuration(135)).toBe("02:15");
    expect(formatVoiceCallDuration(0)).toBe("00:00");
    expect(
      formatVoiceReceiptLabel(
        { title: "Sprint check-in", durationSeconds: 95 } as Pick<
          VoiceCallReceipt,
          "title" | "durationSeconds"
        >,
        "Voice chat",
      ),
    ).toBe("Sprint check-in · 01:35");
    expect(
      formatVoiceReceiptLabel(
        { title: "   ", durationSeconds: 12 } as Pick<
          VoiceCallReceipt,
          "title" | "durationSeconds"
        >,
        "Voice chat",
      ),
    ).toBe("Voice chat · 00:12");
  });
});
