import { RunId } from "@t3tools/contracts/baseSchemas";
import type { KeepWarmMode } from "@t3tools/contracts/threadIdleMode";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";
import {
  keepWarmStatusText,
  threadIdleChoice,
  wightThreadWait,
  wightUsageStatus,
} from "./threadIdleMode.ts";

const thread = {
  archivedAt: null,
  pendingRuntimeRequest: null,
  hasActionableProposedPlan: false,
  status: "idle" as const,
  lastErrorClass: null,
  latestRunId: RunId.make("latest"),
  limitRecovery: null,
};

describe("Wight user status", () => {
  it("explains the quota line and missing provider readings", () => {
    expect(wightUsageStatus(undefined, 80).paused).toBe(true);
    expect(wightUsageStatus({ enabled: true }, 80)).toEqual({
      paused: false,
      text: "This provider reports no usage windows, so the Wight limit cannot be enforced.",
    });
    expect(wightUsageStatus({ enabled: true }, 0).paused).toBe(true);
  });
  it("explains reset recovery and manual recovery while allowing completed work", () => {
    expect(
      wightThreadWait({ ...thread, status: "failed", lastErrorClass: "usage_limit" }),
    ).toContain("reset");
    expect(
      wightThreadWait({ ...thread, status: "failed", lastErrorClass: "provider_error" }),
    ).toContain("failed");
    expect(wightThreadWait({ ...thread, status: "interrupted" })).toContain("interrupted");
    expect(wightThreadWait({ ...thread, status: "completed" })).toBeNull();
    const limitRecovery = {
      runId: thread.latestRunId,
      resetAt: "2026-12-05T19:00:00.000Z",
      autoResume: true,
    };
    expect(wightThreadWait({ ...thread, limitRecovery })).toContain("reset");
    expect(
      wightThreadWait({ ...thread, latestRunId: RunId.make("newer"), limitRecovery }),
    ).toBeNull();
    expect(wightThreadWait({ ...thread, hasActionableProposedPlan: true })).toContain("plan");
  });
});

describe("threadIdleChoice", () => {
  it("reads an ended Wight timer and a stopped keep-warm as off", () => {
    const enabledAt = "2026-11-23T10:00:00.000Z";
    expect(threadIdleChoice(undefined, 0)).toBe("off");
    expect(threadIdleChoice({ type: "wight", enabledAt, expiresAt: 5 }, 4)).toBe("wight");
    expect(threadIdleChoice({ type: "wight", enabledAt, expiresAt: 5 }, 5)).toBe("off");
    const warm = { type: "keepWarm" as const, enabledAt, hiddenRequestAt: null, stopped: null };
    expect(threadIdleChoice(warm, 0)).toBe("keepWarm");
    expect(threadIdleChoice({ ...warm, stopped: { at: enabledAt, reason: "userAway" } }, 0)).toBe(
      "off",
    );
  });

  it("uses per-activation maxAwayMs in keep-warm status and stop copy", () => {
    const hour = 3_600_000;
    const enabledAt = "2026-11-23T10:00:00.000Z";
    const enabledMs = Date.parse(enabledAt);
    const shortWarm: KeepWarmMode = {
      type: "keepWarm",
      enabledAt,
      hiddenRequestAt: null,
      maxAwayMs: 9 * hour,
      stopped: null,
    };
    const manualWarm: KeepWarmMode = {
      type: "keepWarm",
      enabledAt,
      hiddenRequestAt: null,
      stopped: null,
    };
    const shell = {
      latestRunRequestedAt: DateTime.makeUnsafe(enabledMs),
      latestRunStartedAt: DateTime.makeUnsafe(enabledMs),
      latestUserAuthoredMessageAt: DateTime.makeUnsafe(enabledMs + 2 * hour),
    };
    expect(keepWarmStatusText(shortWarm, shell, (ms) => String(ms))).toContain(
      `Stops by itself at ${enabledMs + 11 * hour}.`,
    );
    expect(keepWarmStatusText(manualWarm, shell, (ms) => String(ms))).toContain(
      `Stops by itself at ${enabledMs + 26 * hour}.`,
    );
    expect(
      keepWarmStatusText(
        { ...shortWarm, stopped: { at: enabledAt, reason: "userAway" } },
        shell,
        String,
      ),
    ).toBe("Stopped after 9 hours without your message.");
    expect(
      keepWarmStatusText(
        { ...manualWarm, stopped: { at: enabledAt, reason: "userAway" } },
        shell,
        String,
      ),
    ).toBe("Stopped after 24 hours without your message.");
  });
});
