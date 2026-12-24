import * as Schema from "effect/Schema";
import * as Rpc from "effect/rpc/Rpc";
import * as RpcGroup from "effect/rpc/RpcGroup";
import { EnvironmentAuthorizationError } from "./auth.ts";
import { NonNegativeInt, ThreadId, TurnItemId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import {
  ChatAttachmentId,
  ChatImageAttachment,
  AgentChatFileAttachment,
} from "./chatAttachment.ts";

const header = Schema.String.check(Schema.isMaxLength(4096), Schema.isPattern(/^[^\r\n\0]*$/));
const fields = {
  to: header,
  subject: header,
  body: Schema.String.check(Schema.isMaxLength(131072)),
};
export const OutboundMailFields = Schema.Struct({
  ...fields,
  attachmentIds: Schema.Array(ChatAttachmentId).check(Schema.isMaxLength(8)),
});
export type OutboundMailFields = typeof OutboundMailFields.Type;
export const OutboundMailEnvelope = Schema.Struct({
  ...fields,
  from: header.check(Schema.isMinLength(1)),
  cc: header,
  replyToMessageId: Schema.NullOr(header),
  attachments: Schema.Array(Schema.Union([ChatImageAttachment, AgentChatFileAttachment])).check(
    Schema.isMaxLength(8),
  ),
});
export type OutboundMailEnvelope = typeof OutboundMailEnvelope.Type;
export const OutboundMailChips = Schema.Array(
  TrimmedNonEmptyString.check(Schema.isMaxLength(200)),
).check(Schema.isMaxLength(8));
const base = {
  channel: Schema.Literal("mail"),
  revision: NonNegativeInt,
  envelope: OutboundMailEnvelope,
  chips: OutboundMailChips,
};
export const OutboundMessage = Schema.Union([
  Schema.Struct({ ...base, status: Schema.Literal("draft") }),
  Schema.Struct({ ...base, status: Schema.Literal("sending"), claimed: Schema.Boolean }),
  Schema.Struct({ ...base, status: Schema.Literal("sent"), messageId: TrimmedNonEmptyString }),
  Schema.Struct({ ...base, status: Schema.Literal("failed"), error: TrimmedNonEmptyString }),
  Schema.Struct({ ...base, status: Schema.Literal("discarded") }),
  Schema.Struct({ ...base, status: Schema.Literal("replaced"), replacedBy: TurnItemId }),
]);
export type OutboundMessage = typeof OutboundMessage.Type;
export const OutboundMessageRef = Schema.Struct({ threadId: ThreadId, itemId: TurnItemId });
export type OutboundMessageRef = typeof OutboundMessageRef.Type;
export const OutboundMessageAction = Schema.Struct({
  ...OutboundMessageRef.fields,
  revision: NonNegativeInt,
});
export type OutboundMessageAction = typeof OutboundMessageAction.Type;
export const OutboundMessageEdit = Schema.Struct({
  ...OutboundMessageAction.fields,
  fields: OutboundMailFields,
});
export type OutboundMessageEdit = typeof OutboundMessageEdit.Type;
export const OutboundMessageChip = Schema.Struct({
  ...OutboundMessageAction.fields,
  chip: TrimmedNonEmptyString,
});
export type OutboundMessageChip = typeof OutboundMessageChip.Type;
export class OutboundMessageError extends Schema.TaggedError<OutboundMessageError>()(
  "OutboundMessageError",
  {
    code: Schema.Literals(["conflict", "not_found", "invalid", "unavailable"]),
    message: Schema.String,
  },
) {}
export const OUTBOUND_MESSAGE_WS_METHODS = {
  watch: "outboundMessage.watch",
  edit: "outboundMessage.edit",
  chip: "outboundMessage.chip",
  send: "outboundMessage.send",
  discard: "outboundMessage.discard",
} as const;
const response = {
  success: OutboundMessage,
  error: Schema.Union([OutboundMessageError, EnvironmentAuthorizationError]),
};
export const OutboundMessageRpcGroup = RpcGroup.make(
  Rpc.make(OUTBOUND_MESSAGE_WS_METHODS.watch, {
    ...response,
    payload: OutboundMessageRef,
    stream: true,
  }),
  Rpc.make(OUTBOUND_MESSAGE_WS_METHODS.edit, { ...response, payload: OutboundMessageEdit }),
  Rpc.make(OUTBOUND_MESSAGE_WS_METHODS.send, { ...response, payload: OutboundMessageEdit }),
  Rpc.make(OUTBOUND_MESSAGE_WS_METHODS.chip, { ...response, payload: OutboundMessageChip }),
  Rpc.make(OUTBOUND_MESSAGE_WS_METHODS.discard, { ...response, payload: OutboundMessageAction }),
);
