import * as NodeEvents from "node:events";
import { EventId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";

const events = new NodeEvents.EventEmitter();
export const settlementLayer = Layer.mock(Orchestrator.OrchestratorV2)({
  getThreadShell: (id) => {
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

export const settleThread = (threadId: ThreadId) =>
  Effect.sync(() => {
    const now = DateTime.makeUnsafe("2026-10-20T12:00:00Z");
    const event: OrchestrationV2DomainEvent = {
      id: EventId.make(`settled:${threadId}`),
      type: "thread.settled",
      threadId,
      occurredAt: now,
      payload: {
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
        settledOverride: "settled",
        settledAt: now,
        lastVisitedAt: null,
        deletedAt: null,
      },
    };
    events.emit("event", event);
  });
