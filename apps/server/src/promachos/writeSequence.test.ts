import {
  EventId,
  NodeId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { withWriteSequence } from "./writeSequence.ts";

const now = DateTime.makeUnsafe("2026-12-10T10:00:00.000Z");
const item = (fields: object) =>
  ({
    id: EventId.make("event"),
    type: "turn-item.updated",
    threadId: ThreadId.make("thread"),
    occurredAt: now,
    payload: {
      id: TurnItemId.make("item"),
      threadId: ThreadId.make("thread"),
      runId: RunId.make("run"),
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      title: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      ...fields,
    },
  }) as unknown as OrchestrationV2DomainEvent;
const payload = (event: OrchestrationV2DomainEvent) =>
  event.type === "turn-item.updated" ? (event.payload as Record<string, unknown>) : {};

describe("withWriteSequence", () => {
  it("stamps the writes red lines order, and keeps a failure's first sequence", () => {
    const failed = item({ type: "command_execution", status: "failed", input: "pnpm dev" });
    const passed = item({ type: "command_execution", status: "completed", input: "pnpm dev" });
    expect(payload(withWriteSequence(failed, 12, 10)).writeSequence).toBe(12);
    // A passing command orders nothing, so it is written as it was.
    expect(withWriteSequence(passed, 12, 10)).toBe(passed);
    const reply = item({ type: "assistant_message", status: "completed", text: "Done" });
    expect(payload(withWriteSequence(reply, 13, 10)).writeSequence).toBe(13);

    const row = item({
      type: "subagent",
      status: "failed",
      subagentId: NodeId.make("t1"),
      failures: [
        { runId: RunId.make("r1"), completedAt: "2026-12-10T10:00:00.000Z", sequence: 4 },
        { runId: RunId.make("r2"), completedAt: "2026-12-10T10:01:00.000Z" },
      ],
    });
    expect(payload(withWriteSequence(row, 12, 10)).failures).toEqual([
      { runId: "r1", completedAt: "2026-12-10T10:00:00.000Z", sequence: 4 },
      { runId: "r2", completedAt: "2026-12-10T10:01:00.000Z", sequence: 10 },
    ]);
  });
});
