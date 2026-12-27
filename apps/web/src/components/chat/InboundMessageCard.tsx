import { inboundMessageDisplay } from "@t3tools/client-runtime/promachos/items";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";
import { useGT } from "gt-react";
import { ChevronDownIcon, ChevronUpIcon, PaperclipIcon } from "lucide-react";
import { use, useState } from "react";

import { formatDateTimeTimestamp } from "../../timestampFormat";
import { Badge } from "../ui/badge";
import { MailAppGlyph, MailAttachments, MailRow } from "./MailCardParts";
import { TimelineRowCtx, type TimelineRowSharedState } from "./timelineRowContext";

type InboundMessageItem = Extract<OrchestrationV2TurnItem, { type: "inbound_message" }>;

/** A received mail recorded on the thread: collapsed to one line by default, expandable to read in full. */
export function InboundMessageCard(props: {
  readonly environmentId: EnvironmentId;
  readonly item: InboundMessageItem;
}) {
  const { environmentId, item } = props;
  const gt = useGT();
  const ctx: TimelineRowSharedState | null = use(TimelineRowCtx);
  const [open, setOpen] = useState(false);

  const message = item.inboundMessage;
  const { envelope } = message;
  const statusLabel = gt({ context: "mail status" })`Received`;
  const display = inboundMessageDisplay(message, { mail: gt`Mail`, status: statusLabel });
  const hasSubject = envelope.subject.trim() !== "";
  const formattedDate =
    envelope.receivedAt !== null
      ? formatDateTimeTimestamp(envelope.receivedAt, ctx?.timestampFormat ?? "locale")
      : null;
  const Chevron = open ? ChevronUpIcon : ChevronDownIcon;

  return (
    <section
      data-v2-item-type={item.type}
      aria-label={display.summary}
      className="w-full max-w-xl min-w-0 rounded-2xl border border-border/60 bg-card text-card-foreground"
    >
      <button
        type="button"
        aria-expanded={open}
        data-scroll-anchor-ignore
        onClick={() => setOpen((value) => !value)}
        className="flex w-full min-w-0 cursor-pointer items-center gap-2 rounded-2xl px-3 py-2.5 text-start outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <span className="flex size-7.5 shrink-0 items-center justify-center rounded-lg bg-info">
          <MailAppGlyph />
        </span>
        <span className="shrink-0 text-sm font-semibold">{gt`Mail`}</span>
        <Badge variant="secondary" className="shrink-0">
          {statusLabel}
        </Badge>
        <span className="min-w-0 flex-1 truncate text-sm text-muted-foreground">
          {display.headerDetail}
        </span>
        {envelope.attachments.length > 0 ? (
          <span className="flex shrink-0 items-center gap-0.5 text-xs text-muted-foreground">
            <PaperclipIcon aria-hidden className="size-3.5" />
            {envelope.attachments.length}
          </span>
        ) : null}
        <Chevron aria-hidden className="size-4 shrink-0 text-muted-foreground" />
      </button>
      {open ? (
        <div className="flex min-w-0 flex-col gap-3 border-t border-border/60 px-4 pt-3 pb-4">
          {hasSubject ? (
            <h3 className="text-xl leading-snug font-semibold wrap-anywhere">{envelope.subject}</h3>
          ) : (
            <h3 className="text-xl leading-snug font-semibold text-muted-foreground wrap-anywhere">
              {gt`(No subject)`}
            </h3>
          )}
          <div className="flex min-w-0 flex-col text-sm">
            <MailRow label={gt`From`}>
              <span className="wrap-anywhere">{envelope.from}</span>
            </MailRow>
            {envelope.to.trim() !== "" ? (
              <MailRow label={gt`To`}>
                <span className="wrap-anywhere">{envelope.to}</span>
              </MailRow>
            ) : null}
            {envelope.cc.trim() !== "" ? (
              <MailRow label={gt`Cc`}>
                <span className="wrap-anywhere">{envelope.cc}</span>
              </MailRow>
            ) : null}
            {formattedDate !== null ? (
              <MailRow label={gt({ context: "mail received timestamp" })`Date`}>
                <span className="wrap-anywhere">{formattedDate}</span>
              </MailRow>
            ) : null}
          </div>
          <div className="text-base leading-relaxed whitespace-pre-wrap wrap-anywhere">
            {envelope.body}
          </div>
          {envelope.attachments.length > 0 ? (
            <MailAttachments
              environmentId={environmentId}
              attachments={envelope.attachments}
              onRemove={undefined}
            />
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
