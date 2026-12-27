import type { RemoteClientConnectionState } from "../../../lib/connection";
import type { SettingsSecretValue } from "@t3tools/contracts/settingsSecretValue";

import { hasConfiguredGeminiVoiceKey } from "./promachosVoiceOptions";

export type PromachosVoiceCallButtonReason =
  | "missing_api_key"
  | "disconnected"
  | "read_only"
  | "call_active"
  | null;

export interface PromachosVoiceCallButtonState {
  readonly visible: boolean;
  readonly disabled: boolean;
  readonly reason: PromachosVoiceCallButtonReason;
}

export function resolvePromachosVoiceCallButtonState(input: {
  readonly promachos: boolean;
  readonly hasText: boolean;
  readonly hasAttachments: boolean;
  readonly showStopAction: boolean;
  readonly showResumeAction: boolean;
  readonly canOperateThread: boolean;
  readonly connectionState: RemoteClientConnectionState;
  readonly geminiCredential: SettingsSecretValue | null | undefined;
  readonly isCallActive: boolean;
}): PromachosVoiceCallButtonState {
  // Never show in Code mode, and switch back to Send whenever text/attachments exist.
  if (
    !input.promachos ||
    input.hasText ||
    input.hasAttachments ||
    input.showStopAction ||
    input.showResumeAction
  ) {
    return { visible: false, disabled: true, reason: null };
  }

  if (input.isCallActive) {
    return { visible: true, disabled: true, reason: "call_active" };
  }
  if (input.connectionState !== "connected") {
    return { visible: true, disabled: true, reason: "disconnected" };
  }
  if (!input.canOperateThread) {
    return { visible: true, disabled: true, reason: "read_only" };
  }
  if (!hasConfiguredGeminiVoiceKey(input.geminiCredential)) {
    return { visible: true, disabled: true, reason: "missing_api_key" };
  }
  return { visible: true, disabled: false, reason: null };
}
