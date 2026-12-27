import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OutboundMailEnvelope } from "@t3tools/contracts/outboundMessage";
import { useGT } from "gt-react";
import { FileIcon, XIcon } from "lucide-react";
import { lazy, Suspense, use, type ReactNode } from "react";

import { useAssetUrls } from "../../assets/assetUrls";
import { formatBytes } from "../../lib/formatBytes";
import { isImageAttachment } from "../../types";
import { Button } from "../ui/button";
import type { ExpandedImageItem } from "./ExpandedImagePreview";
import { TimelineRowCtx, type TimelineRowSharedState } from "./timelineRowContext";

const PdfFirstPage = lazy(() => import("../files/PdfFirstPage"));

const THUMBNAIL_WIDTH = 104;

export type MailAttachment = OutboundMailEnvelope["attachments"][number];

/** A white envelope whose flap stays visible; lucide's Mail draws its flap under the body, so a filled body hides it. */
export function MailAppGlyph() {
  return (
    <svg viewBox="0 0 24 24" aria-hidden className="size-5.5">
      <rect x="2" y="4.5" width="20" height="15" rx="2.5" className="fill-white" />
      <path
        d="m3 6.5 9 6.25 9-6.25"
        fill="none"
        className="stroke-info"
        strokeWidth="1.75"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}

export function MailRow(props: { readonly label: string; readonly children: ReactNode }) {
  return (
    <div className="flex min-w-0 items-center gap-3 border-b border-border/60 py-1.5 last:border-b-0">
      <span className="w-10 shrink-0 text-muted-foreground">{props.label}</span>
      <div className="flex min-w-0 flex-1">{props.children}</div>
    </div>
  );
}

export function MailAttachments(props: {
  readonly environmentId: EnvironmentId;
  readonly attachments: ReadonlyArray<MailAttachment>;
  readonly onRemove: ((id: string) => void) | undefined;
}) {
  const gt = useGT();
  const ctx: TimelineRowSharedState | null = use(TimelineRowCtx);
  const urls = useAssetUrls(
    props.environmentId,
    props.attachments.map((attachment) => ({
      _tag: "attachment" as const,
      attachmentId: attachment.id,
      fileName: attachment.name,
      mimeType: attachment.mimeType,
      ...(isImageAttachment(attachment) ? { disposition: "inline" as const } : {}),
    })),
  );
  const resolvedImages = props.attachments.flatMap((attachment, index) => {
    const url = urls[index] ?? null;
    if (!isImageAttachment(attachment) || url === null) return [];
    return [
      {
        id: attachment.id,
        item: {
          src: url,
          name: attachment.name,
          mimeType: attachment.mimeType,
          actionsSource: {
            kind: "image",
            name: attachment.name,
            src: url,
            asset: {
              environmentId: props.environmentId,
              resource: {
                _tag: "attachment" as const,
                attachmentId: attachment.id,
                fileName: attachment.name,
                mimeType: attachment.mimeType,
                disposition: "inline" as const,
              },
            },
          },
        } satisfies ExpandedImageItem,
      },
    ];
  });

  return (
    <div className="-mx-1 flex gap-2 overflow-x-auto px-1 pb-1">
      {props.attachments.map((attachment, index) => {
        const url = urls[index] ?? null;
        const isImage = isImageAttachment(attachment);
        const isPdf = !isImage && attachment.mimeType === "application/pdf";
        const canPreview = ctx !== null && (isImage ? url !== null : attachment.type === "file");
        const fallback = <FileIcon aria-hidden className="size-6 text-muted-foreground" />;
        const handleOpen = () => {
          if (ctx === null) return;
          if (isImage) {
            if (url === null) return;
            const selectedIndex = resolvedImages.findIndex((entry) => entry.id === attachment.id);
            if (selectedIndex < 0) return;
            ctx.onImageExpand({
              images: resolvedImages.map((entry) => entry.item),
              index: selectedIndex,
            });
            return;
          }
          if (attachment.type === "file") {
            ctx.onFileOpen(attachment);
          }
        };
        return (
          <div
            key={attachment.id}
            className="relative flex h-32 w-26 shrink-0 flex-col overflow-hidden rounded-lg border border-border/60 bg-background"
          >
            <button
              type="button"
              disabled={!canPreview}
              aria-label={gt`Open ${{ name: attachment.name }}`}
              onClick={handleOpen}
              className="flex min-h-0 flex-1 cursor-pointer flex-col text-start outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring disabled:cursor-default"
            >
              <div className="flex min-h-0 w-full flex-1 items-start justify-center overflow-hidden bg-muted">
                {url === null ? (
                  <div className="flex size-full items-center justify-center">{fallback}</div>
                ) : isImage ? (
                  <img src={url} alt="" className="size-full object-cover" />
                ) : isPdf ? (
                  <Suspense fallback={null}>
                    <PdfFirstPage
                      src={url}
                      width={THUMBNAIL_WIDTH}
                      sizeBytes={attachment.sizeBytes}
                      fallback={
                        <div className="flex size-full items-center justify-center">{fallback}</div>
                      }
                    />
                  </Suspense>
                ) : (
                  <div className="flex size-full items-center justify-center">{fallback}</div>
                )}
              </div>
              <div className="w-full min-w-0 px-1.5 py-1">
                <p className="truncate text-xs font-medium">{attachment.name}</p>
                <p className="text-2xs text-muted-foreground">
                  {formatBytes(attachment.sizeBytes)}
                </p>
              </div>
            </button>
            {props.onRemove ? (
              <Button
                size="icon-micro"
                variant="media-close"
                className="absolute end-1 top-1"
                aria-label={gt`Remove ${{ name: attachment.name }}`}
                onClick={() => props.onRemove?.(attachment.id)}
              >
                <XIcon aria-hidden />
              </Button>
            ) : null}
          </div>
        );
      })}
    </div>
  );
}
