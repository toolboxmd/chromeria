import { prepareMailFiles, removeMailFiles } from "../../../promachos/OutboundMailFiles.ts";
import * as Schema from "effect/Schema";
import { OutboundMailEnvelope } from "@t3tools/contracts";
import * as Digest from "effect/crypto/Digest";
import { type ChatAttachment, MessageId, OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as AssetSigner from "../../../assets/AssetSigner.ts";
import * as PendingUploadOwners from "../../../assets/PendingUploadOwners.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as ServerBrowser from "../../../preview/ServerBrowser.ts";
import * as AssetAccess from "../../../assets/AssetAccess.ts";
import * as Upload from "../../../assets/AttachmentUpload.ts";
import * as Claims from "../../../orchestration-v2/AttachmentClaims.ts";
import * as ThreadMessageIntake from "../../../orchestration-v2/ThreadMessageIntake.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import { isThreadManagementError, threadManagementFailure } from "../../OrchestratorMcpService.ts";
import {
  assertSendableThread,
  dispatchFailure,
  newCommandId,
  readThread,
  unavailable,
} from "../../threadAccess.ts";
import { AttachmentToolkit } from "./tools.ts";
import * as Staging from "../../../assets/AttachmentStaging.ts";
import { CurrentRequest, requestDigest } from "../../McpRequestReceipts.ts";
import { requestNamespace } from "../../requestIdentity.ts";
import * as Option from "effect/Option";
import { CommandId } from "@t3tools/contracts";

export function resolveAttachmentReferences(
  requested: ReadonlyArray<ChatAttachment>,
  stored: ReadonlyArray<ChatAttachment>,
) {
  const owned = new Map(stored.map((attachment) => [attachment.id, attachment]));
  return Effect.forEach(requested, (attachment) =>
    Effect.gen(function* () {
      const canonical = Claims.attachmentIsPendingUpload(attachment)
        ? attachment
        : owned.get(attachment.id);
      if (canonical !== undefined) return canonical;
      const staging = yield* Effect.serviceOption(Staging.AttachmentStaging);
      const scope = yield* Effect.serviceOption(McpInvocationContext.McpInvocationContext);
      if (Option.isSome(staging) && Option.isSome(scope)) {
        yield* staging.value.verify(scope.value, attachment);
        return attachment;
      }
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message:
          "Attachments must be ready app-owned uploads or already belong to an authorized thread.",
      });
    }),
  );
}

const decodeMail = Schema.decodeUnknownEffect(OutboundMailEnvelope);
const mailFailure = (error: { message: string }) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message: error.message });
const currentMail = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.requireThreadScope(
    yield* McpInvocationContext.McpInvocationContext,
    "Mail cards",
  );
  const threads = yield* ThreadManagement.ThreadManagementService;
  return { scope, threadId: scope.thread.threadId, mail: yield* threads.outboundMessages };
});
export const layer = McpToolAccess.toLayer(
  AttachmentToolkit,
  Effect.gen(function* () {
    const assetSigner = yield* AssetSigner.AssetSigner;
    const digest = yield* Digest.Digest;
    const uploadOwners = yield* PendingUploadOwners.PendingUploadOwners;
    return {
      t3_outbound_message: McpToolAccess.actsAsCaller((input) =>
        Effect.gen(function* () {
          const { scope, threadId, mail } = yield* currentMail;
          const commandId = yield* newCommandId();
          const files = input.attachments ?? [];
          for (const file of files) {
            if (
              !Claims.attachmentIsPendingUpload(file) ||
              !uploadOwners.owns(file.id, McpInvocationContext.pendingUploadOwner(scope))
            )
              return yield* mailFailure({ message: "Use this thread's pending uploads." });
          }
          const { attachments } = yield* Claims.claimPendingAttachments({
            threadId,
            commandId,
            attachments: files,
          });
          const envelope = yield* decodeMail({
            from: input.from,
            to: input.to,
            cc: input.cc ?? "",
            subject: input.subject,
            body: input.body,
            replyToMessageId: input.replyToMessageId ?? null,
            attachments,
          });
          return yield* mail.record({
            threadId,
            commandId,
            envelope,
            chips: input.chips ?? [],
            replaces: input.replaces ? { ...input.replaces, threadId } : undefined,
          });
        }).pipe(Effect.mapError(mailFailure)),
      ),
      t3_outbound_message_read: McpToolAccess.readsAsCaller((input) =>
        Effect.gen(function* () {
          const { threadId, mail } = yield* currentMail;
          return yield* mail.load({ threadId, itemId: input.itemId });
        }).pipe(Effect.mapError(mailFailure)),
      ),
      t3_outbound_message_claim: McpToolAccess.actsAsCaller((input) =>
        Effect.gen(function* () {
          const { threadId, mail } = yield* currentMail;
          const ref = { threadId, itemId: input.itemId, revision: input.revision };
          const { revision, envelope } = yield* mail.claim(ref);
          const attempt = { ...ref, revision };
          return yield* prepareMailFiles(attempt, envelope).pipe(
            Effect.tapError(() =>
              mail
                .report(attempt, { status: "failed", error: "Could not prepare mail files." })
                .pipe(Effect.ensuring(removeMailFiles(attempt))),
            ),
          );
        }).pipe(Effect.mapError(mailFailure)),
      ),
      t3_outbound_message_result: McpToolAccess.actsAsCaller((input) =>
        Effect.gen(function* () {
          const { threadId, mail } = yield* currentMail;
          const result = yield* mail.report(
            { threadId, itemId: input.itemId, revision: input.revision },
            input.result,
          );
          yield* removeMailFiles({ threadId, itemId: input.itemId, revision: input.revision });
          return { itemId: input.itemId, revision: result.revision };
        }).pipe(Effect.mapError(mailFailure)),
      ),
      // A pending upload belongs to its caller until a send claims it, so
      // linked callers may stage the uploads their own sends need.
      t3_attachment_prepare_upload: McpToolAccess.stagesAttachments((input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const authorize = McpToolAccess.recheckAttachmentStaging.pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
          );
          const staging = yield* Effect.serviceOption(Staging.AttachmentStaging);
          const binding = Option.isSome(staging)
            ? yield* staging.value.prepare(
                scope,
                input.upload,
                input.clientRequestId ?? String(yield* newCommandId()),
                input.digest,
              )
            : undefined;
          if (binding === undefined && input.digest !== undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The destination does not support durable attachment staging.",
            });
          yield* authorize;
          const result = yield* Upload.issueAttachmentUploadUrl(
            input.upload,
            binding === undefined
              ? undefined
              : { ...binding, ...(input.digest === undefined ? {} : { digest: input.digest }) },
          ).pipe(
            Effect.provideService(AssetSigner.AssetSigner, assetSigner),
            Effect.mapError(unavailable),
          );
          yield* authorize;
          yield* uploadOwners.record(
            result.attachmentId,
            McpInvocationContext.pendingUploadOwner(scope),
          );
          const transferState =
            binding === undefined || Option.isNone(staging) || input.clientRequestId === undefined
              ? undefined
              : yield* staging.value.inspectTransfer(scope, binding.attachmentId, input.upload);
          yield* authorize;
          const { origin } = scope;
          return {
            ...result,
            ...(origin === undefined ? {} : { uploadUrl: `${origin}${result.relativeUrl}` }),
            ...(transferState === undefined ? {} : { transferState }),
          };
        }),
      ),
      t3_attachment_acquire: McpToolAccess.actsAsCaller((input) =>
        AssetAccess.acquireAttachment(input.resource, input.clientRequestId).pipe(
          Effect.provideService(Digest.Digest, digest),
        ),
      ),
      t3_attachment_inspect: McpToolAccess.readsAsCaller((input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const staging = yield* Effect.serviceOption(Staging.AttachmentStaging);
          if (Option.isNone(staging)) return yield* unavailable();
          if (scope.authority !== undefined && scope.thread === undefined)
            return yield* unavailable();
          const threads = yield* ThreadManagement.ThreadManagementService;
          const authorize = McpToolAccess.recheckAttachmentStaging.pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(ThreadManagement.ThreadManagementService, threads),
          );
          yield* authorize;
          if (input.source.type === "capabilities") {
            const browser = yield* Effect.serviceOption(ServerBrowser.ServerBrowser);
            return {
              type: "capabilities" as const,
              version: 1 as const,
              maxBytes: 52428800 as const,
              ...(Option.isSome(browser) && browser.value.authorizeViewer !== undefined
                ? { previewInputArtifacts: 1 as const }
                : {}),
            };
          }
          const inspection = yield* staging.value.inspectUpload(
            scope,
            input.source.attachmentId,
            input.source.upload,
            authorize,
          );
          return { type: "upload" as const, inspection };
        }),
      ),
      t3_attachment_discard: McpToolAccess.writes(
        (input) =>
          Effect.gen(function* () {
            const scope = yield* McpInvocationContext.McpInvocationContext;
            const staging = yield* Effect.serviceOption(Staging.AttachmentStaging);
            const request = yield* CurrentRequest;
            if (Option.isSome(staging))
              yield* staging.value.discard(scope, input.attachmentId, request);
            else if (
              !uploadOwners.owns(input.attachmentId, McpInvocationContext.pendingUploadOwner(scope))
            ) {
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Only the caller that prepared a pending upload can discard it.",
              });
            }
            if (Option.isNone(staging) || request === undefined)
              yield* Upload.deletePendingAttachment(input.attachmentId);
            yield* uploadOwners.forget(input.attachmentId);
            return {};
          }),
        { linkedCallers: "allowed" },
      ),
      t3_thread_send_attachments: McpToolAccess.writesThreads(
        (input) => [input.threadId],
        (input) =>
          Effect.gen(function* () {
            const { caller, projection } = yield* readThread(
              input.threadId,
              ["messages"],
              input.attachments.every(Claims.attachmentIsPendingUpload)
                ? { messageIds: [] }
                : undefined,
            );
            yield* assertSendableThread(projection.thread, caller?.id);
            if (projection.thread.archivedAt !== null)
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Unarchive the target thread before sending attachments.",
              });
            const attachments = yield* resolveAttachmentReferences(
              input.attachments,
              projection.messages.flatMap((message) => message.attachments),
            );
            const scope = yield* McpInvocationContext.McpInvocationContext;
            const commandId =
              input.clientRequestId === undefined
                ? yield* newCommandId()
                : CommandId.make(
                    `mcp:attachment-send:${requestDigest([requestNamespace(scope), input.clientRequestId])}`,
                  );
            const messageId = MessageId.make(commandId);
            const result = yield* ThreadMessageIntake.sendToThread({
              projectId: projection.thread.projectId,
              threadId: projection.thread.id,
              commandId,
              messageId,
              ...(caller === undefined ? {} : { senderThreadId: caller.id }),
              text: input.message ?? "",
              attachments,
              mode: "auto",
              createdBy: "agent",
              creationSource: "mcp",
            }).pipe(
              Effect.mapError((error) =>
                error._tag === "AttachmentClaimError"
                  ? new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    })
                  : isThreadManagementError(error)
                    ? threadManagementFailure(error)
                    : dispatchFailure(error),
              ),
            );
            return {
              threadId: projection.thread.id,
              messageId: result.message.id,
              ...(result.run === null
                ? ({ runId: null, status: "idle", delivery: "transcript" } as const)
                : { runId: result.run.id, status: result.run.status }),
            };
          }),
      ),
    };
  }),
);
