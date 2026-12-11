import { expect, it } from "@effect/vitest";
import { RunId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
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
  "records unknown_cause when a finished run's background subagent inherits a later deliberate run",
  () =>
    Effect.gen(function* () {
      const launchRunId = RunId.make("run:launch");
      const laterRun = {
        id: parentRunId,
        purpose: {
          version: 1 as const,
          scope: unscoped,
          provenance: { type: "declared" as const },
        },
      };
      const inherited = yield* resolveDelegatedPurposeIntent({
        intent: { version: 1, intent: { type: "inherit" } },
        selection: { revision: 1, scope: issue },
        parentThreadId,
        parentRun: laterRun,
        pendingBackgroundTasks: [{ kind: "subagent", runId: launchRunId }],
      });
      expect(inherited.purpose).toEqual({
        version: 1,
        scope: { type: "unscoped", reason: "unknown_cause" },
        provenance: { type: "parent_run", threadId: parentThreadId, runId: parentRunId },
      });

      const sameRun = yield* resolveDelegatedPurposeIntent({
        intent: { version: 1, intent: { type: "inherit" } },
        selection: { revision: 1, scope: issue },
        parentThreadId,
        parentRun: laterRun,
        pendingBackgroundTasks: [{ kind: "subagent", runId: parentRunId }],
      });
      expect(sameRun.purpose.scope).toEqual(unscoped);

      const unstamped = yield* resolveDelegatedPurposeIntent({
        intent: { version: 1, intent: { type: "inherit" } },
        selection: { revision: 1, scope: issue },
        parentThreadId,
        parentRun: laterRun,
        pendingBackgroundTasks: [{ kind: "subagent" }],
      });
      expect(unstamped.purpose.scope).toEqual(unscoped);

      const command = yield* resolveDelegatedPurposeIntent({
        intent: { version: 1, intent: { type: "inherit" } },
        selection: { revision: 1, scope: issue },
        parentThreadId,
        parentRun: laterRun,
        pendingBackgroundTasks: [{ kind: "command", runId: launchRunId }],
      });
      expect(command.purpose.scope).toEqual(unscoped);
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
