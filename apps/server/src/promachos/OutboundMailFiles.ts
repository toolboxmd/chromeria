import {
  type OutboundMessageAction,
  type OutboundMailEnvelope,
  OutboundMessageError,
} from "@t3tools/contracts/outboundMessage";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { ServerConfig } from "../config.ts";
import { resolveAttachmentPath } from "../attachmentStore.ts";
import { requestDigest } from "../mcp/McpRequestReceipts.ts";

const directory = (root: string, ref: OutboundMessageAction) =>
  `${root}/outbound-mail/${requestDigest([ref.threadId, ref.itemId, ref.revision])}`;

export const removeMailFiles = Effect.fn("OutboundMailFiles.remove")(function* (
  ref: OutboundMessageAction,
) {
  const fs = yield* FileSystem.FileSystem;
  const config = yield* ServerConfig;
  yield* fs
    .remove(directory(config.stateDir, ref), { recursive: true, force: true })
    .pipe(Effect.catch(() => Effect.logWarning("Could not remove materialized mail files.")));
});
export const prepareMailFiles = Effect.fn("OutboundMailFiles.prepare")(function* (
  ref: OutboundMessageAction,
  envelope: OutboundMailEnvelope,
) {
  const { attachments, body, ...headers } = envelope;
  const config = yield* ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const dir = directory(config.stateDir, ref);
  yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 });
  const bodyFile = `${dir}/body.txt`;
  yield* fs.writeFileString(bodyFile, body, { mode: 0o600, flag: "wx" });
  const attachmentPaths = yield* Effect.forEach(attachments, (file, index) =>
    Effect.gen(function* () {
      const source = resolveAttachmentPath({
        attachmentsDir: config.attachmentsDir,
        attachment: file,
      });
      if (!source)
        return yield* new OutboundMessageError({
          code: "invalid",
          message: "Missing mail attachment.",
        });
      const name = file.name.replace(/[/\\]/g, "_");
      if (name === "." || name === "..")
        return yield* new OutboundMessageError({
          code: "invalid",
          message: "Invalid attachment name.",
        });
      const folder = `${dir}/${index}`;
      yield* fs.makeDirectory(folder, { mode: 0o700 });
      const target = `${folder}/${name}`;
      yield* fs.copyFile(source, target);
      return target;
    }),
  );

  return { itemId: ref.itemId, revision: ref.revision, ...headers, bodyFile, attachmentPaths };
});
