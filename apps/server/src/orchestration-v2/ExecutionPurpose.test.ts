import { expect, it } from "@effect/vitest";
import { NodeId, ProviderInstanceId, RunId, ThreadId, TurnItemId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import {
  callingRunIdForShell,
  hasConflictingBackgroundSubagent,
} from "../mcp/McpInvocationContext.ts";
import { purposeAfterAgentLink, resolveDelegatedPurposeIntent } from "./ExecutionPurpose.ts";

const unscoped = { type: "unscoped", reason: "deliberate" } as const;
const issue = {
  type: "single",
  reference: { host: "github.com", repository: "example/repo", kind: "issue", number: 1 },
} as const;
const pr = { type: "single", reference: { ...issue.reference, kind: "pr" } } as const;
const issueUrl = "https://github.com/example/repo/issues/1";
const prUrl = "https://github.com/example/repo/pull/1";
const parentThreadId = ThreadId.make("thread:parent");
const parentRunId = RunId.make("run:parent");

it.each([
  [unscoped, "link", [issueUrl], issue],
  [unscoped, "link", [prUrl], pr],
  [
    unscoped,
    "link",
    ["https://github.com:443/example/repo/issues/1"],
    { type: "single", reference: { ...issue.reference, host: "github.com:443" } },
  ],
  [unscoped, "link", [prUrl, prUrl + "2"], unscoped],
  [pr, "link", [issueUrl], issue],
  [issue, "link", [issueUrl + "2"], issue],
  [issue, "link", [prUrl], issue],
  [pr, "link", [prUrl + "2"], pr],
  [issue, "unlink", [issueUrl], unscoped],
  [pr, "unlink", [prUrl + "2", prUrl], unscoped],
  [issue, "unlink", [prUrl], issue],
  [unscoped, "link", ["https://gitlab.com/group/sub/project/-/merge_requests/42"], unscoped],
] as const)("resolves %j after %s %j", (scope, type, urls, expected) => {
  expect(purposeAfterAgentLink(scope, { type, urls })).toEqual(expected);
});

it.effect("records unknown_cause when omitting intent from a deliberately unscoped parent", () =>
  Effect.gen(function* () {
    const omitted = yield* resolveDelegatedPurposeIntent({
      intent: undefined,
      selection: { revision: 1, scope: issue },
      parentThreadId,
      parentRun: {
        id: parentRunId,
        purpose: { version: 1, scope: unscoped, provenance: { type: "declared" } },
      },
    });
    expect(omitted.purpose).toEqual({
      version: 1,
      scope: { type: "unscoped", reason: "unknown_cause" },
      provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
    });

    const explicitInherit = yield* resolveDelegatedPurposeIntent({
      intent: { version: 1, intent: { type: "inherit" } },
      selection: { revision: 1, scope: issue },
      parentThreadId,
      parentRun: {
        id: parentRunId,
        purpose: { version: 1, scope: unscoped, provenance: { type: "declared" } },
      },
    });
    expect(explicitInherit.purpose.scope).toEqual(unscoped);
  }),
);

it.effect(
  "refuses worker delegation without a task reference and inherits when parent has one",
  () =>
    Effect.gen(function* () {
      const unscopedRun = {
        id: parentRunId,
        purpose: {
          version: 1 as const,
          scope: unscoped,
          provenance: { type: "declared" as const },
        },
      };
      for (const intent of [
        undefined,
        { version: 1 as const, intent: { type: "inherit" as const } },
        { version: 1 as const, intent: { type: "unscoped" as const } },
        { version: 1 as const, intent: { type: "selection" as const, expectedRevision: 0 } },
      ]) {
        const error = yield* Effect.flip(
          resolveDelegatedPurposeIntent({
            intent,
            selection: { revision: 0, scope: unscoped },
            parentThreadId,
            parentRun: unscopedRun,
            requireReference: true,
          }),
        );
        expect(error.reason).toBe("worker_reference_required");
        expect(error.message).toContain("purposeIntent");
      }

      const scopedSelectionError = yield* Effect.flip(
        resolveDelegatedPurposeIntent({
          intent: { version: 1, intent: { type: "selection", expectedRevision: 1 } },
          selection: { revision: 1, scope: issue },
          parentThreadId,
          parentRun: unscopedRun,
          requireReference: true,
        }),
      );
      expect(scopedSelectionError.reason).toBe("worker_reference_required");

      const explicitRef = yield* resolveDelegatedPurposeIntent({
        intent: { version: 1, intent: { type: "reference", reference: issue.reference } },
        selection: { revision: 0, scope: unscoped },
        parentThreadId,
        parentRun: unscopedRun,
        requireReference: true,
      });
      expect(explicitRef.purpose.scope).toEqual(issue);

      const inherited = yield* resolveDelegatedPurposeIntent({
        intent: undefined,
        selection: { revision: 1, scope: issue },
        parentThreadId,
        parentRun: {
          id: parentRunId,
          purpose: { version: 1, scope: issue, provenance: { type: "declared" } },
        },
        requireReference: true,
      });
      expect(inherited.purpose).toEqual({
        version: 1,
        scope: issue,
        provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
      });
    }),
);

it("resolves callingRunIdForShell and detects conflicting background subagents across runs", () => {
  const provider = ProviderInstanceId.make("codex");
  const runA = RunId.make("run:a");
  const runB = RunId.make("run:b");
  const base = {
    archivedAt: null,
    providerInstanceId: provider,
  };

  expect(
    callingRunIdForShell({ ...base, activeRunId: runB, pendingBackgroundTasks: [] }, provider),
  ).toBe(runB);
  expect(
    callingRunIdForShell(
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
  expect(
    callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "turn-item:a", kind: "subagent", providerInstanceId: provider },
        ],
      },
      provider,
      { turnItems: [{ id: TurnItemId.make("turn-item:a"), runId: runA, nativeItemRef: null }] },
    ),
  ).toBe(runA);
  expect(
    callingRunIdForShell(
      {
        ...base,
        activeRunId: null,
        pendingBackgroundTasks: [
          { taskId: "node:a", kind: "subagent", providerInstanceId: provider },
        ],
      },
      provider,
      { subagents: [{ id: NodeId.make("node:a"), runId: runA, nativeTaskRef: null }] },
    ),
  ).toBe(runA);

  // Even when the shell projection hides pendingBackgroundTasks during active run B,
  // raw providerThreads for this thread and active provider_native subagents expose the conflict with run A.
  expect(
    hasConflictingBackgroundSubagent(parentThreadId, provider, runB, {
      providerThreads: [
        {
          appThreadId: parentThreadId,
          providerInstanceId: provider,
          pendingBackgroundTasks: [{ taskId: "sub:a", kind: "subagent", runId: runA }],
        },
      ],
    }),
  ).toBe(true);
  expect(
    hasConflictingBackgroundSubagent(parentThreadId, provider, runB, {
      subagents: [
        {
          id: NodeId.make("node:a"),
          runId: runA,
          origin: "provider_native",
          providerInstanceId: provider,
          status: "running",
          nativeTaskRef: null,
        },
      ],
    }),
  ).toBe(true);
  expect(
    hasConflictingBackgroundSubagent(parentThreadId, provider, runB, {
      providerThreads: [
        {
          appThreadId: parentThreadId,
          providerInstanceId: provider,
          pendingBackgroundTasks: [{ taskId: "sub:b", kind: "subagent", runId: runB }],
        },
      ],
    }),
  ).toBe(false);
  // A separate delegated child thread's providerThread included in the parent's projection
  // cannot use the parent's thread credential and must not trigger a conflict.
  expect(
    hasConflictingBackgroundSubagent(parentThreadId, provider, runB, {
      providerThreads: [
        {
          appThreadId: ThreadId.make("thread:delegated-child"),
          providerInstanceId: provider,
          pendingBackgroundTasks: [{ taskId: "sub:child", kind: "subagent", runId: runA }],
        },
      ],
    }),
  ).toBe(false);
});
