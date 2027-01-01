import { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { agreementMessageText } from "@t3tools/contracts/consultation";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { expect, it } from "vite-plus/test";

import { agreementLine, consultationLine } from "./consultation.ts";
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

it("keeps what became of the agreement, whatever the side chat does or once it is gone", () => {
  for (const agreed of ["agreed", "cancelled"] as const) {
    const marked = {
      ...item,
      consultation: {
        threadId: consulted,
        agreement: { state: agreed, runId: RunId.make("run"), delivery: "queued" as const },
      },
    };
    const talking = sideChat({ status: "running", activeRunId: RunId.make("round") });
    expect(consultationLine(marked, talking)).toMatchObject({ state: agreed, canOpen: true });
    // A reload, or an archived side chat, leaves only the item.
    expect(consultationLine(marked, null)).toMatchObject({ state: agreed, canOpen: true });
    expect(consultationLine(marked, null, true)).toMatchObject({ state: agreed, canOpen: false });
  }
});

it("draws the consulted thread's line from the agreement's message alone", () => {
  const asking = ThreadId.make("asking");
  const message = {
    senderThreadId: asking,
    text: agreementMessageText("/health returned 503\n\nWe retry twice."),
    context: {
      version: 1 as const,
      records: [],
      agreement: { consultationThreadId: sideChatId, askingTitle: "Site rebuild" },
    },
  };
  const line = {
    askingThreadId: asking,
    askingTitle: "Site rebuild",
    outcome: "/health returned 503\n\nWe retry twice.",
    sideChatId,
    canOpen: true,
  };
  expect(agreementLine(message, null)).toEqual(line);
  expect(agreementLine(message, sideChat({ archivedAt: v2Now }))).toEqual(line);
  expect(agreementLine(message, null, true)).toEqual({ ...line, canOpen: false });
  expect(agreementLine(message, sideChat({ deletedAt: v2Now }))?.canOpen).toBe(false);
  expect(agreementLine({ ...message, context: undefined }, null)).toBeNull();
});
