import { serializeRenderedMarkdownFragment } from "@t3tools/shared/markdownClipboard";
import { markdownToPlainText } from "@t3tools/shared/markdownPlainText";
import { useGT } from "gt-react";
import { CheckIcon, CopyIcon } from "lucide-react";
import { useRef, type ComponentProps } from "react";

import { useCopyToClipboard } from "../../hooks/useCopyToClipboard";
import { cn } from "~/lib/utils";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { reportMarkdownActionFailure } from "./markdownActionFailure";

/** Fork: a blockquote that copies as plain text in one click (toolboxmd/chromeria#1446). */
export function CopyableBlockquote({
  className,
  children,
  ...props
}: ComponentProps<"blockquote">) {
  const gt = useGT();
  const ref = useRef<HTMLQuoteElement>(null);
  const { copyToClipboard, isCopied } = useCopyToClipboard({
    timeout: 1200,
    onError: (cause) => reportMarkdownActionFailure({ operation: "copy-blockquote" }, cause),
  });
  const label = isCopied ? gt`Copied` : gt`Copy quote as plain text`;

  // Words marks no block positions, so the quote's Markdown comes from what it rendered.
  const copy = () => {
    if (!ref.current) return;
    copyToClipboard(markdownToPlainText(serializeRenderedMarkdownFragment(ref.current)));
  };

  return (
    <blockquote {...props} ref={ref} className={cn("group/quote", className)}>
      {/* Floated first so the quote's text wraps beside it; select-none keeps it out of copies. */}
      <span
        data-thread-find-ignore=""
        className="float-end ms-1 opacity-0 transition-opacity select-none focus-within:opacity-100 group-hover/quote:opacity-100 pointer-coarse:opacity-100"
      >
        <SharedTooltipTrigger
          label={label}
          render={
            <Button
              type="button"
              variant="ghost-muted"
              size="icon-xs"
              aria-label={label}
              onClick={copy}
            />
          }
        >
          {isCopied ? <CheckIcon className="size-3" /> : <CopyIcon className="size-3" />}
        </SharedTooltipTrigger>
      </span>
      {children}
    </blockquote>
  );
}
