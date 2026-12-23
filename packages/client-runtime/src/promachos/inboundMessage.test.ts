import { InboundMailEnvelope, InboundMessage } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { expect, it } from "vite-plus/test";

import { formatInboundReceivedAt, inboundMessageDisplay } from "./items.ts";

const decodeEnvelope = Schema.decodeUnknownSync(InboundMailEnvelope);
const decodeMessage = Schema.decodeUnknownSync(InboundMessage);
const image = (id: string) => ({
  type: "image" as const,
  id,
  name: "shot.png",
  mimeType: "image/png",
  sizeBytes: 4,
});
const envelope = {
  from: "vendor@example.org",
  to: "",
  cc: "",
  subject: "Invoice",
  body: "Please pay.",
  receivedAt: null,
  sourceMessageId: null,
  attachments: [],
};

it("rejects header newlines and NUL, and caps attachments at 8", () => {
  expect(decodeEnvelope(envelope).from).toBe("vendor@example.org");
  expect(decodeMessage({ channel: "mail", envelope }).channel).toBe("mail");
  expect(
    decodeEnvelope({
      ...envelope,
      attachments: Array.from({ length: 8 }, (_, i) => image(`a${i}`)),
    }).attachments,
  ).toHaveLength(8);
  expect(() => decodeEnvelope({ ...envelope, from: "a\nb" })).toThrow();
  expect(() => decodeEnvelope({ ...envelope, subject: "a\rb" })).toThrow();
  expect(() => decodeEnvelope({ ...envelope, cc: "a\u0000b" })).toThrow();
  expect(() => decodeEnvelope({ ...envelope, from: "" })).toThrow();
  expect(() =>
    decodeEnvelope({
      ...envelope,
      attachments: Array.from({ length: 9 }, (_, i) => image(`b${i}`)),
    }),
  ).toThrow();
});

it("formats a received mail card with and without a subject", () => {
  const message = decodeMessage({ channel: "mail", envelope });
  expect(inboundMessageDisplay(message)).toEqual({
    label: "Received",
    sender: "vendor@example.org",
    subject: "Invoice",
    headerDetail: "vendor@example.org · Invoice",
    summary: "Mail · Received · vendor@example.org · Invoice",
    attachmentCount: 0,
  });
  expect(inboundMessageDisplay(message, { mail: "Poczta", status: "Odebrano" }).summary).toBe(
    "Poczta · Odebrano · vendor@example.org · Invoice",
  );
  const blank = decodeMessage({
    channel: "mail",
    envelope: { ...envelope, from: " Ada ", subject: "  ", attachments: [image("shot")] },
  });
  expect(inboundMessageDisplay(blank)).toEqual({
    label: "Received",
    sender: "Ada",
    subject: "",
    headerDetail: "Ada",
    summary: "Mail · Received · Ada",
    attachmentCount: 1,
  });
});

it("updates cached inbound mail timestamps after a mid-session timezone change", () => {
  const originalTz = process.env.TZ;
  using _restoreTz = {
    [Symbol.dispose]: () => {
      if (originalTz === undefined) delete process.env.TZ;
      else process.env.TZ = originalTz;
    },
  };
  const winterIso = "2026-01-15T12:00:00.000Z";
  const summerIso = "2026-07-15T12:00:00.000Z";
  process.env.TZ = "UTC";
  const inUtc = formatInboundReceivedAt(summerIso, "en-US");
  process.env.TZ = "America/New_York";
  const inNewYork = formatInboundReceivedAt(summerIso, "en-US");
  expect(inUtc).toContain("12:00");
  expect(inNewYork).toContain("8:00");
  expect(inNewYork).not.toBe(inUtc);

  // DST-overlapping offsets across zones must not reuse a formatter bound to the prior IANA zone.
  process.env.TZ = "Europe/Warsaw";
  expect(formatInboundReceivedAt(winterIso, "en-US")).toContain("1:00 PM");
  process.env.TZ = "Europe/London";
  expect(formatInboundReceivedAt(summerIso, "en-US")).toContain("1:00 PM");

  process.env.TZ = "Europe/Warsaw";
  expect(formatInboundReceivedAt(summerIso, "en-US")).toContain("2:00 PM");
  process.env.TZ = "Africa/Johannesburg";
  expect(formatInboundReceivedAt(winterIso, "en-US")).toContain("2:00 PM");

  expect(formatInboundReceivedAt(null, "en-US")).toBeNull();
  expect(formatInboundReceivedAt("not-a-date", "en-US")).toBe("not-a-date");
});
