import { markdownToPlainText } from "@t3tools/shared/markdownPlainText";
import { T, useGT, useMessages } from "gt-react";
import { CheckIcon, CopyIcon } from "lucide-react";
import { useRef } from "react";

import { useCopyToClipboard } from "~/hooks/useCopyToClipboard";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import {
  ANCHORED_COPY_TOAST_TIMEOUT_MS,
  showAnchoredCopyErrorToast,
} from "../ui/anchoredCopyToast";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

/** Fork: copies a message as plain text or as its Markdown (toolboxmd/chromeria#1446). */
export function MessageCopyMenuButton({ text }: { readonly text: string }) {
  const m = useMessages();
  const gt = useGT();
  const ref = useRef<HTMLButtonElement>(null);
  const { copyToClipboard, isCopied } = useCopyToClipboard({
    onError: (error: Error) => showAnchoredCopyErrorToast(ref, error, m),
    timeout: ANCHORED_COPY_TOAST_TIMEOUT_MS,
  });
  const label = isCopied ? gt`Copied` : gt`Copy message`;

  return (
    <Menu>
      <SharedTooltipTrigger
        render={
          <MenuTrigger
            render={
              <Button ref={ref} type="button" size="xs" variant="ghost-muted" aria-label={label} />
            }
          />
        }
        label={label}
      >
        {isCopied ? <CheckIcon className="size-3 text-primary" /> : <CopyIcon className="size-3" />}
      </SharedTooltipTrigger>
      <MenuPopup align="end">
        <MenuItem onClick={() => copyToClipboard(markdownToPlainText(text))}>
          <T>Copy as plain text</T>
        </MenuItem>
        <MenuItem onClick={() => copyToClipboard(text)}>
          <T>Copy as Markdown</T>
        </MenuItem>
      </MenuPopup>
    </Menu>
  );
}
