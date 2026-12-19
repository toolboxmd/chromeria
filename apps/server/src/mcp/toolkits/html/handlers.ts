import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as HtmlRender from "../../../htmlRender/HtmlRender.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { loadCaller } from "../../threadAccess.ts";
import { HtmlPreviewToolkit, HtmlRenderToolkit, type HtmlToolkit } from "./tools.ts";

const INVALID_PAGE_ERRORS = new Set([
  "HtmlRenderFileError",
  "HtmlRenderFileNotFoundError",
  "HtmlRenderFileTooLargeError",
  "HtmlRenderImagesNotFoundError",
  "HtmlRenderImageTooLargeError",
  "HtmlRenderPageTooLargeError",
  "HtmlRenderViewportHeightError",
]);

// Every HTML render error message is built on the server and tells the agent what to do next.
const isMcpFailure = Schema.is(OrchestratorMcpFailure);
const toFailure = (error: { readonly _tag: string; readonly message: string }) =>
  isMcpFailure(error)
    ? error
    : new OrchestratorMcpFailure({
        code:
          error._tag === "HtmlRenderLocalImagesDeniedError"
            ? "capability_denied"
            : INVALID_PAGE_ERRORS.has(error._tag)
              ? "invalid_request"
              : "orchestration_error",
        message: error.message,
      });

// The server reads the file, and each local image the page names, for the caller, so only a thread
// that reads files without asking may pass a path or name a local image; a supervised thread
// passes the HTML and image data its provider already let it read.
const pageSource = Effect.fn("HtmlToolkit.pageSource")(function* (input: {
  readonly html?: string | undefined;
  readonly path?: string | undefined;
}) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  // A linked caller's local paths name files on its own environment, never this host.
  const localImages =
    scope.client?.linked !== true && (yield* loadCaller()).limits.runtimeMode === "full-access";
  if (input.html !== undefined && input.path === undefined) {
    return { html: input.html, localImages };
  }
  if (input.path === undefined || input.html !== undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "Pass exactly one of html or path.",
    });
  }
  if (scope.client?.linked === true) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "Pass html: a path is read only on the caller's own environment.",
    });
  }
  if (!localImages) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Pass html instead of path: only full-access threads may pass a path.",
    });
  }
  return { path: input.path, localImages };
});

const handlers = {
  // Local-file access limits this host browser to T3-launched agents.
  html_preview: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const htmlRender = yield* HtmlRender.HtmlRender;
      const source = yield* pageSource(input);
      const { png, ...preview } = yield* htmlRender
        .preview({
          ...source,
          threadId: scope.thread?.threadId,
          width: input.width,
          appearance: input.appearance,
        })
        .pipe(Effect.mapError(toFailure));
      return {
        ...preview,
        screenshot: {
          mimeType: "image/png" as const,
          data: png,
          width: preview.width,
          height: preview.capturedHeight,
        },
      };
    }),
  ),
  // Linked HTML prepares destination resources; the originating live thread owns publication.
  html_render: McpToolAccess.actsOnResource(
    "thread-resource",
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const { thread } = yield* McpInvocationContext.requireThreadScope(scope, "html_render");
        const htmlRender = yield* HtmlRender.HtmlRender;
        if (scope.client?.linked === true) {
          if (input.html === undefined || input.path !== undefined)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Pass html: a path is read only on the caller's own environment.",
            });
          // Fork: a linked render names images this destination holds for the caller, such as
          // attachments it staged here; peer grants, not this host's runtime mode, admit them.
          const preparedHtml = yield* htmlRender
            .prepare(input.html, true)
            .pipe(Effect.mapError(toFailure));
          yield* McpToolAccess.recheckResource("thread-resource");
          return {
            preparedHtml,
            title: input.title,
            height: input.height,
          };
        }
        const source = yield* pageSource(input);
        const reference = yield* htmlRender
          .publish({
            ...source,
            threadId: thread.threadId,
            title: input.title,
            height: input.height,
          })
          .pipe(Effect.mapError(toFailure));
        return {
          htmlRender: reference,
          message:
            "Shown to the reader above your reply. Don't mention or describe the page; reply with only what it doesn't already say.",
        };
      }),
    "external-unknown",
  ),
} satisfies McpToolAccess.Handlers<typeof HtmlToolkit.tools>;

export const layerPreview = McpToolAccess.toLayer(HtmlPreviewToolkit, {
  html_preview: handlers.html_preview,
});

export const layerRender = McpToolAccess.toLayer(HtmlRenderToolkit, {
  html_render: handlers.html_render,
});
