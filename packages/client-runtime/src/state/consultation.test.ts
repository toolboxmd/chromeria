import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { expect, it } from "vite-plus/test";

import { consultationLine } from "./consultation.ts";
import { v2Now, v2ThreadShell } from "./orchestrationV2TestFixtures.ts";

const consulted = ThreadId.make("consulted");
const sideChatId = ThreadId.make("consultation");
const item = {
  consultation: { threadId: consulted },
  targetThreadId: sideChatId,
  title: "Design system",
};
const sideChat = (overrides: Partial<OrchestrationV2ThreadShell>): OrchestrationV2ThreadShell => ({
  ...v2ThreadShell,
  id: sideChatId,
  activeRunId: null,
  consultationMessageCount: 2,
  ...overrides,
});
const state = (overrides: Partial<OrchestrationV2ThreadShell>) =>
  consultationLine(item, sideChat(overrides))?.state;

it("follows a consultation from its first round through another one", () => {
  const activeRunId = RunId.make("round");
  expect(state({ status: "running", activeRunId })).toBe("talking");
  expect(state({ status: "waiting", activeRunId })).toBe("talking");
  expect(state({ status: "failed" })).toBe("failed");
  expect(state({ status: "interrupted" })).toBe("stopped");
  expect(state({ status: "cancelled" })).toBe("stopped");
  expect(state({ status: "completed" })).toBe("asked");
  // Another round is queued, or already preparing behind a failed one.
  expect(state({ status: "queued" })).toBe("talking");
  expect(state({ status: "failed", activityRunStatus: "preparing" })).toBe("talking");
});

it("keeps the line when the side chat is unloaded, archived or deleted", () => {
  const line = {
    consultedThreadId: consulted,
    consultedTitle: "Design system",
    sideChatId,
    state: "asked",
    messageCount: 2,
    canOpen: true,
  };
  const archived = sideChat({ status: "completed", archivedAt: v2Now });
  expect(consultationLine(item, archived)).toEqual(line);
  // Archived side chats leave the loaded shells, so a reload draws the line from the item alone.
  const unloaded = { ...line, state: "unknown", messageCount: null };
  expect(consultationLine(item, null)).toEqual(unloaded);
  expect(consultationLine(item, null, true)).toEqual({ ...unloaded, canOpen: false });
  expect(consultationLine(item, sideChat({ deletedAt: v2Now }))).toEqual({
    ...unloaded,
    canOpen: false,
  });
  expect(consultationLine({ ...item, consultation: undefined }, archived)).toBeNull();
});
