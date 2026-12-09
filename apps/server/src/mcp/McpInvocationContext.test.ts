import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  McpCapabilityUnavailableError,
  NodeId,
  PreviewAutomationUnavailableError,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as McpInvocationContext from "./McpInvocationContext.ts";

it.effect("reports other missing capabilities with the neutral error", () => {
  const invocation: McpInvocationContext.McpInvocationScope = {
    environmentId: EnvironmentId.make("environment-1"),
    requestNamespace: "provider-session-1",
    thread: {
      threadId: ThreadId.make("thread-1"),
      providerSessionId: "provider-session-1",
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["preview"]),
    issuedAt: 1,
  };

  return Effect.gen(function* () {
    const error = yield* McpInvocationContext.requireMcpCapability("pull-requests").pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
      Effect.flip,
    );

    expect(error).toBeInstanceOf(McpCapabilityUnavailableError);
    expect(error).toMatchObject({
      capability: "pull-requests",
      threadId: invocation.thread?.threadId,
    });

    const scope = yield* McpInvocationContext.requireMcpCapability("preview").pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
    );
    expect(scope).toBe(invocation);
  });
});

it.effect("refuses thread-owned capabilities to a caller signed in from outside a thread", () => {
  const invocation: McpInvocationContext.McpInvocationScope = {
    environmentId: EnvironmentId.make("environment-1"),
    requestNamespace: "client:session-1",
    thread: undefined,
    client: { sessionId: "session-1", label: "Claude Code", access: "auto" },
    capabilities: new Set(["preview", "orchestration"]),
    issuedAt: 1,
  };

  return Effect.gen(function* () {
    const error = yield* McpInvocationContext.requireThreadMcpCapability("preview").pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
      Effect.flip,
    );
    expect(error).toBeInstanceOf(PreviewAutomationUnavailableError);
    expect(error).toMatchObject({ capability: "preview", environmentId: "environment-1" });
    expect(error.threadId).toBeUndefined();
  });
});

it("acts at an administrator's ceiling for a client approved above it", () => {
  const scope = (
    access: McpInvocationContext.McpClientCaller["access"],
    narrowedTo?: McpInvocationContext.ClientModes,
  ): McpInvocationContext.McpInvocationScope => ({
    environmentId: EnvironmentId.make("environment-1"),
    requestNamespace: "client:session-1",
    thread: undefined,
    client: { sessionId: "session-1", label: "Claude Code", access, narrowedTo },
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  });
  const modes = (invocation: McpInvocationContext.McpInvocationScope, ceiling?: "auto") =>
    McpInvocationContext.clientModeCeiling(
      McpInvocationContext.withRuntimeModeCeiling(invocation, ceiling).client,
    );

  expect(modes(scope("full-access"), "auto")).toEqual({
    runtimeMode: "auto",
    interactionMode: "default",
  });
  // A narrower request and the approved mode still win below the ceiling.
  expect(
    modes(
      scope("full-access", { runtimeMode: "approval-required", interactionMode: "plan" }),
      "auto",
    ),
  ).toEqual({ runtimeMode: "approval-required", interactionMode: "plan" });
  expect(modes(scope("auto-accept-edits"), "auto").runtimeMode).toBe("auto-accept-edits");
  expect(modes(scope("full-access")).runtimeMode).toBe("full-access");
  // The scope says what the ceiling is, for a thread caller too.
  expect(
    McpInvocationContext.withRuntimeModeCeiling(scope("full-access"), "auto").runtimeModeCeiling,
  ).toBe("auto");
  expect(
    McpInvocationContext.withRuntimeModeCeiling(
      { ...scope("full-access"), client: undefined },
      "auto",
    ).runtimeModeCeiling,
  ).toBe("auto");
});

it("resolves callingRunIdForShell only when the owning run is unambiguous", () => {
  const provider = ProviderInstanceId.make("codex");
  const runA = RunId.make("run:a");
  const runB = RunId.make("run:b");
  const base = {
    archivedAt: null,
    providerInstanceId: provider,
  };

  expect(
    McpInvocationContext.callingRunIdForShell(
      { ...base, activeRunId: runB, pendingBackgroundTasks: [] },
      provider,
    ),
  ).toBe(runB);

  // Active run B alongside a live background subagent from run A is ambiguous.
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: runB,
        pendingBackgroundTasks: [
          { taskId: "sub:a", kind: "subagent", providerInstanceId: provider, runId: runA },
        ],
      },
      provider,
    ),
  ).toBeNull();

  // Active run B alongside a live background subagent from run B stays unambiguous.
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: runB,
        pendingBackgroundTasks: [
          { taskId: "sub:b", kind: "subagent", providerInstanceId: provider, runId: runB },
        ],
      },
      provider,
    ),
  ).toBe(runB);

  // Idle thread with one subagent resolves via task.runId, turnItems, or subagents.
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "sub:a", kind: "subagent", providerInstanceId: provider, runId: runA },
        ],
      },
      provider,
    ),
  ).toBe(runA);
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "turn-item:a", kind: "subagent", providerInstanceId: provider },
        ],
      },
      provider,
      {
        turnItems: [{ id: TurnItemId.make("turn-item:a"), runId: runA, nativeItemRef: null }],
      },
    ),
  ).toBe(runA);
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "node:a", kind: "subagent", providerInstanceId: provider },
        ],
      },
      provider,
      {
        subagents: [{ id: NodeId.make("node:a"), runId: runA, nativeTaskRef: null }],
      },
    ),
  ).toBe(runA);

  // Multiple runs or unknown run return null.
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "sub:a", kind: "subagent", providerInstanceId: provider, runId: runA },
          { taskId: "sub:b", kind: "subagent", providerInstanceId: provider, runId: runB },
        ],
      },
      provider,
    ),
  ).toBeNull();
  expect(
    McpInvocationContext.callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "sub:unknown", kind: "subagent", providerInstanceId: provider },
        ],
      },
      provider,
    ),
  ).toBeNull();
});
