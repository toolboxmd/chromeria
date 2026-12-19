import * as Schema from "effect/Schema";
import { IsoDateTime } from "./baseSchemas.ts";
import { ChatImageAttachment, AgentChatFileAttachment } from "./chatAttachment.ts";

const header = Schema.String.check(Schema.isMaxLength(4096), Schema.isPattern(/^[^\r\n\0]*$/));
export const InboundMailEnvelope = Schema.Struct({
  from: header.check(Schema.isMinLength(1)),
  to: header,
  cc: header,
  subject: header,
  receivedAt: Schema.NullOr(IsoDateTime),
  body: Schema.String.check(Schema.isMaxLength(131072)),
  sourceMessageId: Schema.NullOr(header),
  attachments: Schema.Array(Schema.Union([ChatImageAttachment, AgentChatFileAttachment])).check(
    Schema.isMaxLength(8),
  ),
});
export type InboundMailEnvelope = typeof InboundMailEnvelope.Type;
export const InboundMessage = Schema.Struct({
  channel: Schema.Literal("mail"),
  envelope: InboundMailEnvelope,
});
export type InboundMessage = typeof InboundMessage.Type;
