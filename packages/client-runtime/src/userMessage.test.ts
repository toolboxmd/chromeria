import { describe, expect, it } from "vite-plus/test";

import {
  GuestMessageId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ComposerContextId } from "@t3tools/contracts/composerContext";
import { agreementMessageText } from "@t3tools/contracts/consultation";

import {
  resolveChildRequestNoticeState,
  resolveUserMessageDelivery,
  resolveUserMessageFileCards,
  resolveUserMessageGrouping,
  resolveUserMessagePresentation,
  withLiteralBareMarkers,
} from "./userMessage.ts";

describe("resolveUserMessageFileCards", () => {
  const file = {
    type: "file" as const,
    id: "report",
    name: "report.pdf",
    mimeType: "application/pdf",
    sizeBytes: 1024,
  };
  const record = {
    ...file,
    version: 1 as const,
    kind: "file" as const,
    contextId: ComposerContextId.make("report"),
    label: file.name,
    attachmentId: file.id,
  };
  const context = { version: 1 as const, records: [record] };
  const reference = "[report.pdf](t3-context://v1/file/report)";

  it("shows file cards for bare attachments and bound file references", () => {
    for (const text of ["", " \n", reference]) {
      expect(resolveUserMessageFileCards({ text, attachments: [file], context })).toEqual([file]);
    }
    expect(
      resolveUserMessageFileCards({
        text: `${reference}\n${reference}`,
        attachments: [file],
        context,
      }),
    ).toEqual([file]);
  });

  it("keeps words and unavailable or non-file references in the bubble", () => {
    for (const text of [
      `read ${reference}`,
      "[missing.pdf](t3-context://v1/file/missing)",
      "[report.pdf](t3-context://v1/mention/report)",
    ]) {
      expect(resolveUserMessageFileCards({ text, attachments: [file], context })).toBeNull();
    }
    expect(resolveUserMessageFileCards({ text: reference, attachments: [file] })).toBeNull();
    expect(
      resolveUserMessageFileCards({
        text: reference,
        attachments: [file],
        context: {
          version: 1,
          records: [
            {
              version: 1,
              kind: "file",
              contextId: record.contextId,
              label: file.name,
              payload: {},
            },
          ],
        },
      }),
    ).toBeNull();
    expect(
      resolveUserMessageFileCards({
        text: reference,
        attachments: [{ ...file, id: "other" }],
        context,
      }),
    ).toBeNull();
  });
});

describe("resolveUserMessagePresentation", () => {
  it("shows a guest's own words and name, not the attributed text the agent reads", () => {
    expect(
      resolveUserMessagePresentation({
        role: "user",
        createdBy: "user",
        text: "Message from guest Sam, sent by the owner:\n\nWhy?",
        context: {
          guest: {
            guestMessageId: GuestMessageId.make("guest-message:one"),
            name: "Sam",
            text: "Why?",
          },
        },
      }),
    ).toEqual({ text: "Why?", attribution: "guest", scheduledTaskId: undefined, guestName: "Sam" });
  });

  it("shows an agreement's outcome without the heading the agent reads", () => {
    expect(
      resolveUserMessagePresentation({
        role: "user",
        createdBy: "agent",
        text: agreementMessageText("/health returned 503"),
        context: {
          agreement: { consultationThreadId: ThreadId.make("side-chat"), askingTitle: "Rebuild" },
        },
      }),
    ).toEqual({ text: "/health returned 503", attribution: "agent", scheduledTaskId: undefined });
  });

  it("attributes older server-sent restart continuations to T3 Code, not another agent", () => {
    const text = "Note: the T3 server restarted.";
    expect(
      resolveUserMessagePresentation({
        role: "user",
        createdBy: "agent",
        creationSource: "server",
        text,
      }),
    ).toMatchObject({ attribution: "t3code" });
    for (const creationSource of ["mcp", "provider"] as const) {
      expect(
        resolveUserMessagePresentation({ role: "user", createdBy: "agent", creationSource, text }),
      ).toMatchObject({ attribution: "agent" });
    }
    // Fork: the descendant-request relay (childThreads/requestWake.ts) wakes ancestors as the system.
    const wake = {
      id: "child-request:thread:child:runtime-request:1:thread:parent",
      role: "user",
      creationSource: "server" as const,
      text: "Descendant thread:child is waiting for an approval (runtime-request:1).",
    };
    expect(resolveUserMessagePresentation({ ...wake, createdBy: "system" })).toMatchObject({
      attribution: "t3code",
    });
    // A client send is stamped as the user whatever source and id it claims.
    expect(resolveUserMessagePresentation({ ...wake, createdBy: "user" })).toMatchObject({
      attribution: null,
    });
    for (const action of [{ action: "send" }, { action: "chip", chip: "Shorter" }] as const) {
      const outboundMessage = { itemId: TurnItemId.make("mail:1"), ...action };
      const mail = {
        ...wake,
        id: "mail:1",
        text: "Agent instructions",
        context: { outboundMessage },
      };
      expect(resolveUserMessagePresentation({ ...mail, createdBy: "system" })).toMatchObject({
        attribution: "agent",
        text: action.action === "send" ? "Mail · Send" : "Mail · Shorter",
      });
      expect(resolveUserMessagePresentation({ ...mail, createdBy: "user" })).toMatchObject({
        attribution: null,
        text: mail.text,
      });
    }
    // A wake naming its child is that child's notice; the same claim from a client stays the user's.
    const childRequest = {
      childThreadId: ThreadId.make("thread:child"),
      requestId: RuntimeRequestId.make("runtime-request:1"),
      kind: "approval" as const,
    };
    const notice = { ...wake, context: { childRequest } };
    expect(resolveUserMessagePresentation({ ...notice, createdBy: "system" })).toEqual({
      text: wake.text,
      attribution: "child",
      scheduledTaskId: undefined,
      childRequest,
    });
    expect(resolveUserMessagePresentation({ ...notice, createdBy: "user" })).toMatchObject({
      attribution: null,
    });
    expect(
      resolveUserMessageGrouping(
        { ...notice, createdBy: "system" },
        { role: "user", text: "hi" },
        undefined,
      ).groupedWithPrevious,
    ).toBe(false);
  });
});

describe("resolveChildRequestNoticeState", () => {
  const requestId = RuntimeRequestId.make("runtime-request:1");
  const resolved = { kind: "command", status: "resolved" } as const;

  it.each([
    ["the child's shell still names it", { id: requestId }, undefined, "waiting"],
    ["the child's detail is not loaded", null, undefined, "unknown"],
    ["aged out of the child's loaded history", null, null, "settled"],
    ["the shell names another request", { id: RuntimeRequestId.make("other") }, null, "settled"],
    ["detail still pending", null, { kind: "command", status: "pending" }, "waiting"],
    ["accepted", null, { ...resolved, decision: "accept" }, "approved"],
    ["accepted for the session", null, { ...resolved, decision: "acceptForSession" }, "approved"],
    ["accepted always", null, { ...resolved, decision: "acceptAlways" }, "approved"],
    ["declined", null, { ...resolved, decision: "decline" }, "declined"],
    ["cancelled by its answer", null, { ...resolved, decision: "cancel" }, "declined"],
    ["resolved without a decision", null, resolved, "answered"],
    ["a question resolved", null, { kind: "user_input", status: "resolved" }, "answered"],
    [
      "a question dismissed",
      null,
      { kind: "user_input", status: "resolved", decision: "cancel" },
      "declined",
    ],
    ["expired", null, { kind: "command", status: "expired" }, "closed"],
    ["cancelled", null, { kind: "user_input", status: "cancelled" }, "closed"],
  ] as const)("%s", (_name, pendingRuntimeRequest, request, expected) => {
    expect(resolveChildRequestNoticeState({ requestId, pendingRuntimeRequest, request })).toBe(
      expected,
    );
  });
});

describe("resolveUserMessageDelivery", () => {
  const steer = (status: "pending" | "completed") => ({
    role: "user",
    text: "steer",
    inputIntent: "steer" as const,
    projectedItem: { item: { status } },
  });

  it.each([
    { previous: "completed", label: { isSteer: true, state: "unread" } },
    { previous: "pending", label: null },
  ] as const)("labels an unread steer below a $previous one: $label", ({ previous, label }) => {
    const current = steer("pending");
    expect(
      resolveUserMessageDelivery({
        intent: current.inputIntent,
        status: current.projectedItem.item.status,
        continuesSteer: resolveUserMessageGrouping(current, steer(previous), undefined)
          .continuesSteer,
      }),
    ).toEqual(label);
  });
});

describe("withLiteralBareMarkers", () => {
  it.each([
    ["1.", "1\\."],
    ["-", "\\-"],
    ["##", "\\##"],
    [">", "\\>"],
    ["1.\r\n\n2)", "1\\.\r\n\n2\\)"],
  ])("keeps the typed marker of %j visible", (text, literal) => {
    expect(withLiteralBareMarkers(text)).toBe(literal);
  });

  it.each(["1. a\n2.", "# Title", "---"])("leaves %j as Markdown", (text) => {
    expect(withLiteralBareMarkers(text)).toBe(text);
  });
});
