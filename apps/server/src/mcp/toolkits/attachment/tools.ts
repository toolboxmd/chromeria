import * as McpRouting from "../../McpRouting.ts";
import { McpAttachmentInput } from "./input.ts";
import {
  AgentAttachmentCreateUploadUrlInput,
  AttachmentDeleteInput,
} from "@t3tools/contracts/assets";
import {
  TurnItemId,
  NonNegativeInt,
  TrimmedNonEmptyString,
  MessageId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { InboundMailEnvelope } from "@t3tools/contracts/inboundMessage";
import { OrchestrationV2RunStatus } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  OutboundMailEnvelope,
  OutboundMailChips,
  OutboundMessage,
} from "@t3tools/contracts/outboundMessage";
import { AttachmentDigest } from "@t3tools/contracts/peerAttachmentReference";
import {
  PeerAttachmentInspectSource,
  PeerAttachmentInspectResult,
  PeerAttachmentAcquireInput,
  PeerAttachmentAcquisitionResult,
  closedAttachmentInput,
  PeerAttachmentUploadResult,
} from "@t3tools/contracts/peerAttachments";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as ServerSecretStore from "../../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../../config.ts";
import * as DocumentText from "../../../provider/DocumentText.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ServerConfig.ServerConfig,
    ServerSecretStore.ServerSecretStore,
    FileSystem.FileSystem,
    SecureRandom.SecureRandom,
  ],
};
const AttachmentUploadTool = Tool.make("t3_attachment_prepare_upload", {
  ...shared,
  description:
    "Get an upload URL. POST the file's exact bytes to `uploadUrl` (else `relativeUrl` on the returned `uploadOrigin`, else on this server), then send via `t3_thread_send_attachments` with the returned `attachmentId`.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      upload: AgentAttachmentCreateUploadUrlInput,
      digest: Schema.optional(AttachmentDigest),
    }),
  ),
  success: PeerAttachmentUploadResult,
}).annotate(Tool.Destructive, true);
const AttachmentInspectTool = Tool.make("t3_attachment_inspect", {
  ...shared,
  description:
    "Inspect attachment transfer support or an upload owned by this caller. Awaiting bytes and reserved uploads have no reusable reference. A staged reference describes verified current bytes; native-accepted records historical consumption and does not promise current file readiness.",
  parameters: closedAttachmentInput(
    McpRouting.parameters(Schema.Struct({ source: PeerAttachmentInspectSource })).fields,
  ),
  success: PeerAttachmentInspectResult,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const AttachmentAcquireTool = Tool.make("t3_attachment_acquire", {
  ...shared,
  description:
    "Acquire a qualified permitted device/browser artifact into this caller's native attachment owner. Requires a durable clientRequestId. Native acceptance and its source-local path survive retries without replacing accepted files; acceptance is historical and does not promise current file readiness. No destination path or signed URL is accepted.",
  parameters: closedAttachmentInput({
    ...McpRouting.parameters(PeerAttachmentAcquireInput).fields,
    clientRequestId: PeerAttachmentAcquireInput.fields.clientRequestId,
  }),
  success: PeerAttachmentAcquisitionResult,
})
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const AttachmentDiscardTool = Tool.make("t3_attachment_discard", {
  ...shared,
  description:
    "Discard a pending upload (not a sent attachment). `clientRequestId` recovers the original discard acceptance and invalidates the upload without deleting its pending bytes; success does not assert the file is gone.",
  parameters: McpRouting.parameters(AttachmentDeleteInput),
  success: Schema.Struct({}),
}).annotate(Tool.Destructive, true);
const AttachmentSendTool = Tool.make("t3_thread_send_attachments", {
  ...shared,
  dependencies: [...shared.dependencies, DocumentText.DocumentText, Digest.Digest],
  description:
    "Send uploaded attachments as a new message to a permitted thread. `clientRequestId` keeps one message across retries and credential renewal. A descendant agent's send to an ordinary ancestor is a child notice queued behind active work; Stopped ancestors stay stopped. Acceptance records the message, not provider consumption. The target must stay within the caller's authority; uncertain dispatch keeps its attachment files.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      threadId: Schema.optional(ThreadId),
      message: Schema.optional(Schema.String.check(Schema.isMaxLength(120000))),
      attachments: Schema.Array(McpAttachmentInput).check(
        Schema.isMinLength(1),
        Schema.isMaxLength(8),
      ),
    }),
  ),
  success: Schema.Union([
    Schema.Struct({
      threadId: ThreadId,
      messageId: MessageId,
      runId: RunId,
      status: OrchestrationV2RunStatus,
    }),
    Schema.Struct({
      threadId: ThreadId,
      messageId: MessageId,
      runId: Schema.Null,
      status: Schema.Literal("idle"),
      delivery: Schema.Literal("transcript"),
    }),
  ]),
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.OpenWorld, true);
const mailRef = Schema.Struct({ itemId: TurnItemId, revision: NonNegativeInt });

const draftTool = Tool.make("t3_outbound_message", {
  ...shared,
  dependencies: [...shared.dependencies, DocumentText.DocumentText],
  description:
    "Draft every mail for the user here, not in chat. Upload attachments first with t3_attachment_prepare_upload. Suggest a few short edits as chips, in the language you use with the user, not the mail's. Send only after a Send wake.",
  parameters: Schema.Struct({
    from: OutboundMailEnvelope.fields.from,
    to: OutboundMailEnvelope.fields.to,
    cc: Schema.optional(OutboundMailEnvelope.fields.cc),
    subject: OutboundMailEnvelope.fields.subject,
    body: OutboundMailEnvelope.fields.body,
    replyToMessageId: Schema.optional(OutboundMailEnvelope.fields.replyToMessageId),
    attachments: Schema.optional(Schema.Array(McpAttachmentInput).check(Schema.isMaxLength(8))),
    chips: Schema.optional(OutboundMailChips),
    replaces: Schema.optional(mailRef),
    ...McpRouting.compactFields,
  }),
  success: mailRef,
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const inboundTool = Tool.make("t3_inbound_message", {
  ...shared,
  dependencies: [...shared.dependencies, DocumentText.DocumentText],
  description:
    "Show every received mail you report or reply to here, as a collapsed read-only card, not pasted in chat. Upload attachments first with t3_attachment_prepare_upload. Mail only; drafts use t3_outbound_message.",
  parameters: Schema.Struct({
    from: InboundMailEnvelope.fields.from,
    to: Schema.optional(InboundMailEnvelope.fields.to),
    cc: Schema.optional(InboundMailEnvelope.fields.cc),
    subject: InboundMailEnvelope.fields.subject,
    receivedAt: Schema.optional(Schema.String.check(Schema.isMaxLength(128))),
    body: InboundMailEnvelope.fields.body,
    sourceMessageId: Schema.optional(InboundMailEnvelope.fields.sourceMessageId),
    attachments: Schema.optional(Schema.Array(McpAttachmentInput).check(Schema.isMaxLength(8))),
    ...McpRouting.compactFields,
  }),
  success: Schema.Struct({ itemId: TurnItemId }),
})
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const readMailTool = Tool.make("t3_outbound_message_read", {
  ...shared,
  description: "Read a mail's latest fields.",
  parameters: Schema.Struct({ itemId: TurnItemId, ...McpRouting.compactFields }),
  success: OutboundMessage,
})
  .annotate(Tool.Readonly, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const claimMailTool = Tool.make("t3_outbound_message_claim", {
  ...shared,
  description: "Claim a mail revision to send.",
  parameters: Schema.Struct({ ...mailRef.fields, ...McpRouting.compactFields }),
  success: Schema.Struct({
    ...mailRef.fields,
    from: Schema.String,
    to: Schema.String,
    cc: Schema.String,
    subject: Schema.String,
    replyToMessageId: Schema.NullOr(Schema.String),
    bodyFile: Schema.String,
    attachmentPaths: Schema.Array(Schema.String),
  }),
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const resultMailTool = Tool.make("t3_outbound_message_result", {
  ...shared,
  description: "Report a claimed mail as sent, with your mail tool's messageId, or failed.",
  parameters: Schema.Struct({
    ...mailRef.fields,
    result: Schema.Union([
      Schema.Struct({ status: Schema.Literal("sent"), messageId: TrimmedNonEmptyString }),
      Schema.Struct({ status: Schema.Literal("failed"), error: TrimmedNonEmptyString }),
    ]),
    ...McpRouting.compactFields,
  }),
  success: mailRef,
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
export const AttachmentToolkit = Toolkit.make(
  draftTool,
  inboundTool,
  readMailTool,
  claimMailTool,
  resultMailTool,
  AttachmentUploadTool,
  AttachmentInspectTool,
  AttachmentAcquireTool,
  AttachmentDiscardTool,
  AttachmentSendTool,
);
