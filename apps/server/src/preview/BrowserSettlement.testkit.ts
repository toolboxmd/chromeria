import * as NodeEvents from "node:events";
import { EventId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";

type ThreadShell = ReturnType<typeof liveThreadShell>;

const events = new NodeEvents.EventEmitter();
const customShells = new Map<string, ThreadShell>();
let eventSequence = 0;

export const resetSettlementTestkit = () => {
  customShells.clear();
  eventSequence = 0;
};

export const setThreadShell = (threadId: ThreadId, overrides: Partial<ThreadShell> = {}) => {
  const shell: ThreadShell = {
    ...liveThreadShell(threadId),
    ...overrides,
    id: threadId,
  };
  customShells.set(threadId, shell);
  return shell;
};

const defaultThreadPayload = (threadId: ThreadId): OrchestrationV2AppThread => {
  const now = DateTime.makeUnsafe("2026-10-20T12:00:00Z");
  return {
    id: threadId,
    projectId: ProjectId.make("browser-project"),
    title: "Browser thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.1" },
    createdBy: "user",
    creationSource: "web",
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
};

export const settlementLayer = Layer.mock(Orchestrator.OrchestratorV2)({
  getThreadShell: (id) => {
    const custom = customShells.get(id);
    if (custom) return Effect.succeed(custom);
    const shell = {
      ...liveThreadShell(id),
      ...(id === "browser-test-thread-linked"
        ? { linkOrigin: { sessionId: "peer", label: "Remote" } }
        : {}),
      title:
        id === "browser-test-thread"
          ? "Checkout https://example.test/secret"
          : id === "browser-test-thread-sibling"
            ? "Sibling"
            : "Other work",
    };
    const rootThreadId = ThreadId.make("browser-test-thread-grandparent");
    const parent = ThreadId.make("browser-test-thread-parent");
    const parentThreadId =
      id === parent
        ? rootThreadId
        : id === "browser-test-thread" || id === "browser-test-thread-sibling"
          ? parent
          : null;
    return Effect.succeed(
      parentThreadId === null
        ? shell
        : {
            ...shell,
            lineage: { rootThreadId, parentThreadId, relationshipToParent: "subagent" as const },
          },
    );
  },
  streamDomainEvents: Stream.callback<OrchestrationV2DomainEvent>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const listener = (event: OrchestrationV2DomainEvent) => Queue.offerUnsafe(queue, event);
        events.on("event", listener);
        return listener;
      }),
      (listener) => Effect.sync(() => events.off("event", listener)),
    ),
  ),
});

export const settleThread = (
  threadId: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
) =>
  Effect.sync(() => {
    const now = DateTime.makeUnsafe("2026-10-20T12:00:00Z");
    const base = customShells.get(threadId);
    const payload: OrchestrationV2AppThread = {
      ...defaultThreadPayload(threadId),
      ...base,
      ...overrides,
      id: threadId,
      lastVisitedAt: overrides.lastVisitedAt ?? base?.lastVisitedAt ?? null,
      settledOverride: "settled",
      settledAt: now,
    };
    if (base)
      customShells.set(threadId, {
        ...base,
        ...overrides,
        settledOverride: "settled",
        settledAt: now,
      });
    const event: OrchestrationV2DomainEvent = {
      id: EventId.make(`settled:${threadId}:${++eventSequence}`),
      type: "thread.settled",
      threadId,
      occurredAt: now,
      payload,
    };
    events.emit("event", event);
  });

export const unsettleThread = (
  threadId: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
) =>
  Effect.sync(() => {
    const now = DateTime.makeUnsafe("2026-10-20T12:00:01Z");
    const base = customShells.get(threadId);
    const payload: OrchestrationV2AppThread = {
      ...defaultThreadPayload(threadId),
      ...base,
      ...overrides,
      id: threadId,
      lastVisitedAt: overrides.lastVisitedAt ?? base?.lastVisitedAt ?? null,
      settledOverride: "active",
      settledAt: null,
      unsettledAt: now,
    };
    if (base)
      customShells.set(threadId, {
        ...base,
        ...overrides,
        settledOverride: "active",
        settledAt: null,
        unsettledAt: now,
      });
    const event: OrchestrationV2DomainEvent = {
      id: EventId.make(`unsettled:${threadId}:${++eventSequence}`),
      type: "thread.unsettled",
      threadId,
      occurredAt: now,
      payload,
    };
    events.emit("event", event);
  });
