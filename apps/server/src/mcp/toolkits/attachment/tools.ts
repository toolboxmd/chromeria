import * as McpRouting from "../../McpRouting.ts";
import { McpAttachmentInput } from "./input.ts";
import {
  OutboundMailEnvelope,
  OutboundMailChips,
  OutboundMessage,
  TurnItemId,
  NonNegativeInt,
  TrimmedNonEmptyString,
  AgentAttachmentCreateUploadUrlInput,
  PeerAttachmentInspectSource,
  PeerAttachmentInspectResult,
  PeerAttachmentAcquireInput,
  PeerAttachmentAcquisitionResult,
  closedAttachmentInput,
  PeerAttachmentUploadResult,
  AttachmentDeleteInput,
  AttachmentDigest,
  MessageId,
  RunId,
  ThreadId,
  OrchestrationV2RunStatus,
  OrchestratorMcpFailure,
} from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";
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
  dependencies: [...shared.dependencies, DocumentText.DocumentText],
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
    "Present an editable mail draft in this conversation instead of writing it in chat. Returns immediately. Use t3_attachment_prepare_upload first for each attachment. Supply suggested edits as chips. To revise a draft, pass replaces with its current itemId and revision. Never send until the card Send action wakes you.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      from: OutboundMailEnvelope.fields.from,
      to: OutboundMailEnvelope.fields.to,
      cc: Schema.optional(OutboundMailEnvelope.fields.cc),
      subject: OutboundMailEnvelope.fields.subject,
      body: OutboundMailEnvelope.fields.body,
      replyToMessageId: Schema.optional(OutboundMailEnvelope.fields.replyToMessageId),
      attachments: Schema.optional(Schema.Array(McpAttachmentInput).check(Schema.isMaxLength(8))),
      chips: Schema.optional(OutboundMailChips),
      replaces: Schema.optional(mailRef),
    }),
  ),
  success: mailRef,
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const readMailTool = Tool.make("t3_outbound_message_read", {
  ...shared,
  description:
    "Read the current mail draft and revision in this conversation before revising it. Reading is never approval to send.",
  parameters: McpRouting.parameters(Schema.Struct({ itemId: TurnItemId })),
  success: OutboundMessage,
})
  .annotate(Tool.Readonly, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
const claimMailTool = Tool.make("t3_outbound_message_claim", {
  ...shared,
  description:
    "Only after a card Send wake, claim that exact itemId and revision once. Use the returned From, To, Cc, subject, reply target, bodyFile and attachmentPaths unchanged with gog or himalaya. Report the returned revision using t3_outbound_message_result. Never repeat a delivery on conflict or unknown outcome.",
  parameters: McpRouting.parameters(mailRef),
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
  description:
    "Report the claim revision and the mail tool's actual messageId on success. Report failed for an error or unknown outcome and do not resend.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      ...mailRef.fields,
      result: Schema.Union([
        Schema.Struct({ status: Schema.Literal("sent"), messageId: TrimmedNonEmptyString }),
        Schema.Struct({ status: Schema.Literal("failed"), error: TrimmedNonEmptyString }),
      ]),
    }),
  ),
  success: mailRef,
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);
export const AttachmentToolkit = Toolkit.make(
  draftTool,
  readMailTool,
  claimMailTool,
  resultMailTool,
  AttachmentUploadTool,
  AttachmentInspectTool,
  AttachmentAcquireTool,
  AttachmentDiscardTool,
  AttachmentSendTool,
);
