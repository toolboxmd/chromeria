import { describe, expect, it } from "vite-plus/test";

import { startRefusal } from "./startRefusal.ts";

const switchRefused = {
  _tag: "OrchestratorDispatchError",
  message: "Failed to dispatch orchestration command message.dispatch (c).",
  cause: { _tag: "ProviderSwitchPlanError", cause: "bare history transfer unsupported" },
};

describe("startRefusal", () => {
  it.each([
    {
      row: "a disabled instance holds the start",
      error: { _tag: "ThreadManagementProviderInstanceDisabledError", message: "disabled" },
      rejected: false,
      expected: { type: "hold" },
    },
    {
      row: "an unavailable provider holds the start",
      error: { _tag: "OrchestratorMcpFailure", code: "provider_unavailable", message: "gone" },
      rejected: false,
      expected: { type: "hold" },
    },
    {
      row: "an unavailable model holds the start",
      error: { _tag: "OrchestratorMcpFailure", code: "model_unavailable", message: "gone" },
      rejected: false,
      expected: { type: "hold" },
    },
    {
      row: "a malformed candidate is final and skips no candidate",
      error: {
        _tag: "OrchestratorMcpFailure",
        code: "invalid_request",
        message: "Option serviceTier must be one of fast, flex.",
      },
      rejected: false,
      expected: {
        type: "final",
        tryFallback: false,
        reason: "Option serviceTier must be one of fast, flex",
      },
    },
    {
      row: "a rejected dispatch is final and names its innermost cause",
      error: switchRefused,
      rejected: true,
      expected: { type: "final", tryFallback: true, reason: "bare history transfer unsupported" },
    },
    {
      row: "a replayed rejection names the recorded detail",
      error: {
        _tag: "OrchestratorCommandPreviouslyRejectedError",
        message: "Command c was previously rejected: The thread was deleted.",
        detail: "The thread was deleted.",
      },
      rejected: true,
      expected: { type: "final", tryFallback: true, reason: "The thread was deleted" },
    },
    {
      row: "any other failure without a rejected receipt is retried",
      error: switchRefused,
      rejected: false,
      expected: { type: "retry" },
    },
  ])("$row", ({ error, rejected, expected }) => {
    expect(startRefusal(error, rejected)).toEqual(expected);
  });
});
