import {
  createOutboundMailDraft,
  outboundMessageDisplay,
  type OutboundMailDraftState,
  type OutboundMailTransport,
} from "@t3tools/client-runtime/promachos/items";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  type EnvironmentId,
  type OrchestrationV2TurnItem,
  type OutboundMailEnvelope,
  type OutboundMailFields,
  type OutboundMessage,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import {
  ChevronDownIcon,
  ChevronUpIcon,
  FileIcon,
  PaperclipIcon,
  SendIcon,
  XIcon,
} from "lucide-react";
import { lazy, Suspense, useEffect, useState, useSyncExternalStore, type ReactNode } from "react";

import { useAssetUrls } from "../../assets/assetUrls";
import { formatBytes } from "../../lib/formatBytes";
import { cn } from "../../lib/utils";
import { useEnvironmentQuery } from "../../state/query";
import { useEnvironmentScope } from "../../state/session";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Textarea } from "../ui/textarea";
import { outboundMailTransport, outboundMessageWatch } from "./outboundMessageRpc";

const PdfFirstPage = lazy(() => import("../files/PdfFirstPage"));

const THUMBNAIL_WIDTH = 104;

type OutboundMessageItem = Extract<OrchestrationV2TurnItem, { type: "outbound_message" }>;
type Attachment = OutboundMailEnvelope["attachments"][number];

const STATUS_BADGE = {
  draft: "outline",
  sending: "info",
  sent: "success",
  failed: "error",
  discarded: "secondary",
  replaced: "secondary",
} as const satisfies Record<OutboundMessage["status"], string>;

const isLive = (message: OutboundMessage) =>
  message.status === "draft" || message.status === "failed" || message.status === "sending";

/** The shared draft session as an external store for `useSyncExternalStore`. */
function createDraftStore(initial: OutboundMessage, transport: OutboundMailTransport) {
  const listeners = new Set<() => void>();
  let snapshot: OutboundMailDraftState | null = null;
  const draft = createOutboundMailDraft({
    initial,
    transport,
    onChange: (state) => {
      snapshot = state;
      for (const listener of listeners) listener();
    },
  });
  snapshot = draft.state();
  return {
    draft,
    subscribe: (listener: () => void) => {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    getSnapshot: () => snapshot ?? draft.state(),
  };
}

/** A mail the agent drafted: read, edit and send it in place; sent and replaced mails fold to one line. */
export function OutboundMessageCard(props: {
  readonly environmentId: EnvironmentId;
  readonly item: OutboundMessageItem;
}) {
  const { environmentId, item } = props;
  const gt = useGT();
  const canRead = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const ref = { threadId: item.threadId, itemId: item.id };
  const watched = useEnvironmentQuery(
    canRead && isLive(item.outboundMessage)
      ? outboundMessageWatch({ environmentId, input: ref })
      : null,
  ).data;
  const [store] = useState(() =>
    createDraftStore(item.outboundMessage, outboundMailTransport(environmentId, ref)),
  );
  const { draft } = store;
  const state = useSyncExternalStore(store.subscribe, store.getSnapshot);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- feeds the timeline snapshot into the shared draft session, which keeps the newest revision
  useEffect(() => draft.receive(item.outboundMessage), [draft, item.outboundMessage]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- feeds the server's watch stream into the shared draft session
  useEffect(() => {
    if (watched) draft.receive(watched);
  }, [draft, watched]);
  // No dispose on unmount: a virtualized row leaves the screen mid-edit, and its pending save should still land.

  const message = state.message;
  const status = message.status;
  const statusLabel = {
    draft: gt({ context: "mail status" })`Draft`,
    sending: gt({ context: "mail status" })`Sending`,
    sent: gt({ context: "mail status" })`Sent`,
    failed: gt({ context: "mail status" })`Failed`,
    discarded: gt({ context: "mail status" })`Discarded`,
    replaced: gt({ context: "mail status" })`Replaced`,
  }[status];
  const display = outboundMessageDisplay(message, { mail: gt`Mail`, status: statusLabel });
  const [openOverride, setOpenOverride] = useState<{ status: string; open: boolean } | null>(null);
  const open = openOverride?.status === status ? openOverride.open : !display.collapsed;
  const [editingRequested, setEditing] = useState(false);
  const editable = display.editable && canOperate;
  const editing = editingRequested && editable;

  const fields = state.fields;
  const edit = (patch: Partial<OutboundMailFields>) => draft.edit({ ...fields, ...patch });
  const attachments = fields.attachmentIds.flatMap((id) => {
    const attachment = message.envelope.attachments.find((candidate) => candidate.id === id);
    return attachment ? [attachment] : [];
  });
  const blocked = state.pending !== null || !editable;
  const failure =
    state.failure === null
      ? null
      : state.failure.kind === "conflict"
        ? gt`This mail changed on another device. Check it and try again.`
        : state.failure.message || gt`Could not update the mail.`;

  const send = async () => {
    if ((await draft.send())?.ok) setEditing(false);
  };
  const chip = async (text: string) => {
    if ((await draft.chip(text))?.ok) setEditing(false);
  };

  const Chevron = open ? ChevronUpIcon : ChevronDownIcon;
  const terminal = status === "replaced" || status === "discarded";

  return (
    <section
      data-v2-item-type={item.type}
      aria-label={display.summary}
      className={cn(
        "w-full max-w-xl min-w-0 rounded-2xl border border-border/60 bg-card text-card-foreground",
        terminal && "opacity-70",
      )}
    >
      <button
        type="button"
        aria-expanded={open}
        data-scroll-anchor-ignore
        onClick={() => setOpenOverride({ status, open: !open })}
        className="flex w-full min-w-0 cursor-pointer items-center gap-2 rounded-2xl px-3 py-2.5 text-start outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <span className="flex size-7.5 shrink-0 items-center justify-center rounded-lg bg-info">
          <MailAppGlyph />
        </span>
        <span className="shrink-0 text-sm font-semibold">{gt`Mail`}</span>
        <Badge variant={STATUS_BADGE[status]} className="shrink-0">
          {statusLabel}
        </Badge>
        <span className="min-w-0 flex-1 truncate text-sm text-muted-foreground">{fields.to}</span>
        {attachments.length > 0 ? (
          <span className="flex shrink-0 items-center gap-0.5 text-xs text-muted-foreground">
            <PaperclipIcon aria-hidden className="size-3.5" />
            {attachments.length}
          </span>
        ) : null}
        <Chevron aria-hidden className="size-4 shrink-0 text-muted-foreground" />
      </button>
      {open ? (
        <div className="flex min-w-0 flex-col gap-3 border-t border-border/60 px-4 pt-3 pb-4">
          {editing ? (
            <Input
              aria-label={gt`Subject`}
              value={fields.subject}
              onChange={(event) => edit({ subject: event.currentTarget.value })}
            />
          ) : (
            <h3 className="text-xl leading-snug font-semibold wrap-anywhere">{fields.subject}</h3>
          )}
          <div className="flex min-w-0 flex-col text-sm">
            <MailRow label={gt`From`}>
              <span className="truncate">{message.envelope.from}</span>
            </MailRow>
            <MailRow label={gt`To`}>
              {editing ? (
                <Input
                  size="sm"
                  aria-label={gt`To`}
                  value={fields.to}
                  onChange={(event) => edit({ to: event.currentTarget.value })}
                />
              ) : (
                <span className="wrap-anywhere">{fields.to}</span>
              )}
            </MailRow>
            {message.envelope.cc.trim() ? (
              <MailRow label={gt`Cc`}>
                <span className="wrap-anywhere">{message.envelope.cc}</span>
              </MailRow>
            ) : null}
          </div>
          {editing ? (
            <Textarea
              aria-label={gt`Message`}
              value={fields.body}
              onChange={(event) => edit({ body: event.currentTarget.value })}
            />
          ) : (
            <div className="text-base leading-relaxed whitespace-pre-wrap wrap-anywhere">
              {fields.body}
            </div>
          )}
          {attachments.length > 0 ? (
            <MailAttachments
              environmentId={environmentId}
              attachments={attachments}
              onRemove={
                editing
                  ? (id) =>
                      edit({
                        attachmentIds: fields.attachmentIds.filter((kept) => kept !== id),
                      })
                  : undefined
              }
            />
          ) : null}
          {state.conflict ? (
            <p className="rounded-lg border border-warning/40 bg-warning/8 px-3 py-2 text-sm">
              <T>This mail changed on another device. Your edits are kept and save over it.</T>
            </p>
          ) : null}
          {display.error !== null ? (
            <p className="text-sm text-destructive-foreground wrap-anywhere">{display.error}</p>
          ) : null}
          {failure !== null ? (
            <p className="text-sm text-destructive-foreground wrap-anywhere">{failure}</p>
          ) : null}
          {editable && message.chips.length > 0 ? (
            <div className="flex flex-wrap gap-1.5">
              {message.chips.map((text) => (
                <Button
                  key={text}
                  size="sm-pill"
                  variant="outline"
                  disabled={blocked}
                  onClick={() => void chip(text)}
                >
                  {text}
                </Button>
              ))}
            </div>
          ) : null}
          {editable ? (
            <div className="flex flex-wrap items-center gap-2">
              <Button disabled={blocked || !fields.to.trim()} onClick={() => void send()}>
                <SendIcon aria-hidden />
                {state.pending === "send" ? gt`Sending…` : gt`Send`}
              </Button>
              <Button
                variant="outline"
                disabled={state.pending !== null}
                onClick={() => setEditing(!editing)}
              >
                {editing ? gt`Done` : gt({ context: "verb, edit a mail draft" })`Edit`}
              </Button>
              {editing ? (
                <span className="text-xs text-muted-foreground" aria-live="polite">
                  {state.saving || state.unsaved ? gt`Saving…` : gt`Saved`}
                </span>
              ) : null}
            </div>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}

/** A white envelope whose flap stays visible; lucide's Mail draws its flap under the body, so a filled body hides it. */
function MailAppGlyph() {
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

function MailRow(props: { readonly label: string; readonly children: ReactNode }) {
  return (
    <div className="flex min-w-0 items-center gap-3 border-b border-border/60 py-1.5 last:border-b-0">
      <span className="w-10 shrink-0 text-muted-foreground">{props.label}</span>
      <div className="flex min-w-0 flex-1">{props.children}</div>
    </div>
  );
}

function MailAttachments(props: {
  readonly environmentId: EnvironmentId;
  readonly attachments: ReadonlyArray<Attachment>;
  readonly onRemove: ((id: string) => void) | undefined;
}) {
  const gt = useGT();
  const urls = useAssetUrls(
    props.environmentId,
    props.attachments.map((attachment) => ({
      _tag: "attachment" as const,
      attachmentId: attachment.id,
      fileName: attachment.name,
      mimeType: attachment.mimeType,
      ...(attachment.type === "image" ? { disposition: "inline" as const } : {}),
    })),
  );
  return (
    <div className="-mx-1 flex gap-2 overflow-x-auto px-1 pb-1">
      {props.attachments.map((attachment, index) => {
        const url = urls[index] ?? null;
        const isPdf = attachment.mimeType === "application/pdf";
        const fallback = <FileIcon aria-hidden className="size-6 text-muted-foreground" />;
        return (
          <div
            key={attachment.id}
            className="relative flex h-32 w-26 shrink-0 flex-col overflow-hidden rounded-lg border border-border/60 bg-background"
          >
            <div className="flex min-h-0 flex-1 items-start justify-center overflow-hidden bg-muted">
              {url === null ? (
                <div className="flex size-full items-center justify-center">{fallback}</div>
              ) : attachment.type === "image" ? (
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
            <div className="min-w-0 px-1.5 py-1">
              <p className="truncate text-xs font-medium">{attachment.name}</p>
              <p className="text-2xs text-muted-foreground">{formatBytes(attachment.sizeBytes)}</p>
            </div>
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
