import { expect, it } from "vite-plus/test";
import { TurnItemId, type OutboundMessage } from "@t3tools/contracts";
import { outboundMessageDisplay } from "./items.ts";

const base = {
  channel: "mail",
  revision: 1,
  chips: [],
  envelope: {
    from: "a@example.org",
    to: "b@example.org",
    cc: "",
    replyToMessageId: null,
    subject: "Lunch",
    body: "Today?",
    attachments: [],
  },
} as const;
it.each([
  [{ ...base, status: "draft" }, true, false, "Draft"],
  [{ ...base, status: "failed", error: "Unknown outcome" }, true, false, "Failed"],
  [{ ...base, status: "sending", claimed: false }, false, false, "Sending"],
  [{ ...base, status: "sent", messageId: "sent-1" }, false, true, "Sent"],
  [{ ...base, status: "discarded" }, false, true, "Discarded"],
  [{ ...base, status: "replaced", replacedBy: TurnItemId.make("next") }, false, true, "Replaced"],
] satisfies Array<[OutboundMessage, boolean, boolean, string]>)(
  "displays %o",
  (message, editable, collapsed, label) => {
    expect(outboundMessageDisplay(message)).toEqual({
      editable,
      collapsed,
      label,
      summary: `Mail · ${label} · b@example.org`,
      error: message.status === "failed" ? message.error : null,
    });
  },
);
