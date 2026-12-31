import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import * as Effect from "effect/Effect";

import { makeXAiPromptCompletionRuntime as makeProductionXAiPromptCompletionRuntime } from "./server/xaiAcpExtension.ts";

export {
  GROK_DEFAULT_INSTANCE_ID,
  GROK_PROVIDER,
  GrokProviderCapabilitiesV2,
  grokLaunchRuntimeMode,
  makeGrokAcpAdapterFlavor,
  makeGrokAdapterV2,
  type GrokAdapterV2Options,
} from "./server/adapter.ts";
export {
  GROK_ACP_CANCEL_META,
  GROK_ACP_INITIALIZE_META,
  grokAcpRuntimeProcessOwnership,
  makeGrokAcpRuntime,
} from "./server/acpSupport.ts";
export {
  buildGrokModelCapabilities,
  buildInitialGrokProviderSnapshot,
  checkGrokProviderStatus,
  grokSlashCommandsFromInitialize,
  parseGrokModelsCliOutput,
} from "./server/status.ts";
export { makeGrokTextGeneration } from "./server/textGeneration.ts";
export { grokUsageResponseToLimits, readGrokAccount } from "./server/usageLimits.ts";
export {
  extractXAiAcpSubagentUpdate,
  normalizeXAiAcpToolCallState,
  registerXAiBackgroundTaskTracking,
  xAiRateLimitedErrorCode,
} from "./server/xaiAcpExtension.ts";

/** Numbers prompt ids from 1 per runtime, as the recorded Grok transcripts expect. */
export const makeXAiPromptCompletionRuntime = (
  runtime: AcpSessionRuntime.AcpSessionRuntime["Service"],
) => {
  let promptCount = 0;
  return makeProductionXAiPromptCompletionRuntime(runtime, {
    allocatePromptFallbackId: Effect.sync(() => `t3-xai-prompt-${++promptCount}`),
  });
};
