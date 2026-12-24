import {
  outboundMessageDisplay,
  type OutboundMailFailure,
} from "@t3tools/client-runtime/promachos/items";
import { formatAttachmentSize } from "@t3tools/client-runtime/state/attachments";
import type { TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { OutboundMailEnvelope, OutboundMessage } from "@t3tools/contracts/outboundMessage";
import { msg } from "gt-i18n";
import { useLayoutEffect, useRef, useState, type Ref } from "react";
import { type StackNavigationProp, useNavigation } from "nitro-ui-navigation";
import {
  Image,
  ScrollView,
  ScrollViewContent,
  Text,
  TextInput,
  type TextInputRef,
  View,
} from "nitro-ui-renderer";

import {
  type MessageResolver as M,
  useFormattingLocale,
  useMessages,
} from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { useAssetUrlState } from "../../state/assets.ts";
import { useOutboundMail } from "../../state/outboundMail.ts";
import { Button } from "../../ui/Button.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { imageLoaderFor } from "../../ui/RemoteImage.tsx";
import { type Theme, useTheme } from "../../ui/theme.ts";
import { openAttachment } from "../files/openAttachment.ts";
import { PdfFilePreview } from "../files/PdfFilePreview.tsx";
import { isImageAttachment } from "../thread/MessageAttachments.tsx";

type Attachment = OutboundMailEnvelope["attachments"][number];

const MAIL_BLUE = "#1A7CF5";
const TILE_WIDTH = 104;
const TILE_HEIGHT = 128;
const THUMB_HEIGHT = 84;

function statusLabel(status: OutboundMessage["status"], m: M) {
  switch (status) {
    case "draft":
      return m(msg({ context: "mail status" })`Draft`);
    case "sending":
      return m(msg({ context: "mail status" })`Sending`);
    case "sent":
      return m(msg({ context: "mail status" })`Sent`);
    case "failed":
      return m(msg({ context: "mail status" })`Failed`);
    case "discarded":
      return m(msg({ context: "mail status" })`Discarded`);
    case "replaced":
      return m(msg({ context: "mail status" })`Replaced`);
  }
}

function failureText(failure: OutboundMailFailure | null, m: M) {
  if (failure === null) return null;
  switch (failure.kind) {
    case "unauthorized":
      return m(msg("You don't have permission to change this mail."));
    case "not_found":
      return m(msg("This mail is no longer available."));
    case "conflict":
      return m(msg("This mail changed on another device."));
    case "invalid":
    case "unavailable":
      return failure.message || m(msg("The mail could not be updated."));
  }
}

/** The app-style mail mark: a white envelope on a blue rounded square. */
function MailMark() {
  return (
    <View
      layout={{ width: 30, height: 30, alignItems: "center", justifyContent: "center" }}
      style={{ background: MAIL_BLUE, cornerRadius: 8 }}
    >
      <Icon name="envelope.fill" size={16} color="#FFFFFF" />
    </View>
  );
}

function pillColors(theme: Theme, status: OutboundMessage["status"], editable: boolean) {
  if (status === "failed") return { text: theme.danger, background: theme.groupedCard };
  return editable
    ? { text: theme.primary, background: theme.groupedCard }
    : { text: theme.muted, background: theme.groupedCard };
}

/** apps/mobile's OutboundMailCard: an agent's mail draft, editable until it is sent. */
export function OutboundMailCard(props: {
  readonly threadRef: ScopedThreadRef;
  readonly itemId: TurnItemId;
  readonly message: OutboundMessage;
}) {
  const theme = useTheme();
  const m = useMessages();
  const { draft, state } = useOutboundMail({
    environmentId: props.threadRef.environmentId,
    threadId: props.threadRef.threadId,
    itemId: props.itemId,
    initial: props.message,
  });
  const { message, fields } = state;
  const label = statusLabel(message.status, m);
  const display = outboundMessageDisplay(message, { mail: m(msg("Mail")), status: label });
  const failure = failureText(state.failure, m);
  const [toggled, setToggled] = useState<{ status: string; expanded: boolean } | null>(null);
  const expanded = toggled?.status === message.status ? toggled.expanded : !display.collapsed;
  const [editing, setEditing] = useState(false);
  const isEditing = editing && display.editable && state.pending === null;
  const recipient = useRef<TextInputRef>(null);
  const subject = useRef<TextInputRef>(null);
  const body = useRef<TextInputRef>(null);
  // Nitro reads defaultValue only at mount. setText preserves the selection without remounting.
  useLayoutEffect(() => {
    if (!isEditing || state.unsaved) return;
    recipient.current?.setText(fields.to);
    subject.current?.setText(fields.subject);
    body.current?.setText(fields.body);
  }, [isEditing, state.unsaved, fields.to, fields.subject, fields.body]);
  const attachments = message.envelope.attachments.filter((file) =>
    fields.attachmentIds.includes(file.id),
  );
  const toggle = () => setToggled({ status: message.status, expanded: !expanded });
  const pill = pillColors(theme, message.status, display.editable);
  const outer = { paddingLeft: 16, paddingRight: 16, paddingBottom: 12 };
  const frame = {
    background: theme.cardAlt,
    cornerRadius: 20,
    borderColor: theme.border,
  };

  if (!expanded) {
    return (
      <View layout={outer}>
        <Pressable
          onPress={toggle}
          layout={{
            minHeight: 48,
            flexDirection: "row",
            alignItems: "center",
            gap: 10,
            paddingLeft: 12,
            paddingRight: 12,
            borderWidth: 1,
          }}
          style={{
            ...frame,
            opacity: display.editable || message.status === "sent" ? 1 : 0.7,
          }}
        >
          <MailMark />
          <Text fontSize={14} color={theme.foreground} numberOfLines={1} layout={{ flex: 1 }}>
            {display.summary}
          </Text>
          <Icon name="chevron.down" size={12} color={theme.iconSubtle} />
        </Pressable>
      </View>
    );
  }

  const editFields = (change: Partial<typeof fields>) =>
    draft.edit({ ...draft.state().fields, ...change });

  return (
    <View layout={outer}>
      <View layout={{ borderWidth: 1 }} style={frame}>
        <Pressable
          onPress={toggle}
          layout={{
            minHeight: 48,
            flexDirection: "row",
            alignItems: "center",
            gap: 10,
            paddingLeft: 12,
            paddingRight: 12,
            paddingTop: 10,
            paddingBottom: 10,
          }}
        >
          <MailMark />
          <Text fontSize={16} fontWeight="bold" color={theme.foreground}>
            {m(msg("Mail"))}
          </Text>
          <View
            layout={{ paddingLeft: 8, paddingRight: 8, paddingTop: 2, paddingBottom: 2 }}
            style={{ background: pill.background, cornerRadius: 10 }}
          >
            <Text fontSize={11} fontWeight="medium" color={pill.text}>
              {display.label}
            </Text>
          </View>
          <Text fontSize={14} color={theme.muted} numberOfLines={1} layout={{ flex: 1 }}>
            {fields.to}
          </Text>
          {attachments.length > 0 ? (
            <View layout={{ flexDirection: "row", alignItems: "center", gap: 2 }}>
              <Icon name="paperclip" size={12} color={theme.iconSubtle} />
              <Text fontSize={12} color={theme.muted}>
                {String(attachments.length)}
              </Text>
            </View>
          ) : null}
          <Icon name="chevron.up" size={12} color={theme.iconSubtle} />
        </Pressable>
        <View layout={{ gap: 12, paddingLeft: 16, paddingRight: 16, paddingBottom: 16 }}>
          {isEditing ? (
            <TextInput
              ref={subject}
              defaultValue={fields.subject}
              placeholder={m(msg("Subject"))}
              onTextChanged={(change) => editFields({ subject: change.text })}
              layout={{ minHeight: 32 }}
            />
          ) : (
            <Text fontSize={19} lineHeight={24} fontWeight="semibold" color={theme.foreground}>
              {fields.subject}
            </Text>
          )}
          <View>
            <HeaderRow
              label={m(msg({ context: "mail sender" })`From`)}
              value={message.envelope.from}
            />
            <HeaderRow
              label={m(msg({ context: "mail recipient" })`To`)}
              inputRef={recipient}
              value={fields.to}
              onChange={
                isEditing ? (to) => editFields({ to: to.replace(/[\r\n]/g, "") }) : undefined
              }
            />
            {message.envelope.cc ? (
              <HeaderRow
                label={m(msg({ context: "mail copy recipients" })`Cc`)}
                value={message.envelope.cc}
              />
            ) : null}
          </View>
          {isEditing ? (
            <TextInput
              ref={body}
              defaultValue={fields.body}
              multiline
              onTextChanged={(change) => editFields({ body: change.text })}
              layout={{ minHeight: 120, maxHeight: 260 }}
            />
          ) : (
            <Text fontSize={16} lineHeight={24} color={theme.foreground} numberOfLines={0}>
              {fields.body}
            </Text>
          )}
          {attachments.length > 0 ? (
            <ScrollView layout={{ flex: undefined, flexDirection: "row", height: TILE_HEIGHT }}>
              <ScrollViewContent layout={{ flexDirection: "row", gap: 8 }}>
                {attachments.map((attachment) => (
                  <AttachmentTile
                    key={attachment.id}
                    threadRef={props.threadRef}
                    attachment={attachment}
                    onRemove={
                      isEditing
                        ? () =>
                            editFields({
                              attachmentIds: draft
                                .state()
                                .fields.attachmentIds.filter((id) => id !== attachment.id),
                            })
                        : undefined
                    }
                  />
                ))}
              </ScrollViewContent>
            </ScrollView>
          ) : null}
          {display.error !== null ? (
            <Text fontSize={14} color={theme.danger}>
              {display.error}
            </Text>
          ) : null}
          {state.conflict ? (
            <Text fontSize={14} color={theme.muted}>
              {m(msg("This mail changed on another device. Your edits are kept here."))}
            </Text>
          ) : failure !== null ? (
            <Text fontSize={14} color={theme.danger}>
              {failure}
            </Text>
          ) : null}
          {display.editable && !isEditing && message.chips.length > 0 ? (
            <View layout={{ flexDirection: "row", flexWrap: "wrap", gap: 8 }}>
              {message.chips.map((chip) => (
                <Pressable
                  key={chip}
                  onPress={() => {
                    if (state.pending === null) void draft.chip(chip);
                  }}
                  layout={{
                    minHeight: 36,
                    justifyContent: "center",
                    paddingLeft: 14,
                    paddingRight: 14,
                    borderWidth: 1,
                  }}
                  style={{
                    borderColor: theme.border,
                    cornerRadius: 18,
                    opacity: state.pending === null ? 1 : 0.4,
                  }}
                >
                  <Text fontSize={14} color={theme.foreground}>
                    {chip}
                  </Text>
                </Pressable>
              ))}
            </View>
          ) : null}
          {display.editable ? (
            <View layout={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
              <View layout={{ flex: 1 }}>
                <Button
                  label={
                    state.pending === "send"
                      ? m(msg({ context: "mail status" })`Sending`)
                      : m(msg({ context: "verb, sends the mail" })`Send`)
                  }
                  tone="primary"
                  fullWidth
                  disabled={state.pending !== null || fields.to.trim() === ""}
                  onPress={() => {
                    const shown = {
                      ...fields,
                      to: recipient.current?.text ?? fields.to,
                      subject: subject.current?.text ?? fields.subject,
                      body: body.current?.text ?? fields.body,
                    };
                    setEditing(false);
                    void draft.send(shown);
                  }}
                />
              </View>
              <Button
                label={
                  isEditing ? m(msg("Done")) : m(msg({ context: "verb, edits the mail" })`Edit`)
                }
                tone="secondary"
                disabled={state.pending !== null}
                onPress={() => setEditing(!isEditing)}
              />
            </View>
          ) : null}
          {isEditing ? (
            <Text fontSize={12} color={theme.muted}>
              {state.saving || state.unsaved ? m(msg("Saving…")) : m(msg("Saved"))}
            </Text>
          ) : null}
        </View>
      </View>
    </View>
  );
}

function HeaderRow(props: {
  readonly label: string;
  readonly value: string;
  readonly inputRef?: Ref<TextInputRef>;
  readonly onChange?: ((value: string) => void) | undefined;
}) {
  const theme = useTheme();
  return (
    <View layout={{ gap: 0 }}>
      <View layout={{ height: 1 }} style={{ background: theme.separator }} />
      <View
        layout={{
          minHeight: 40,
          flexDirection: "row",
          alignItems: "center",
          gap: 12,
          paddingTop: 8,
          paddingBottom: 8,
        }}
      >
        <Text fontSize={14} color={theme.muted} layout={{ width: 48 }}>
          {props.label}
        </Text>
        {props.onChange ? (
          <TextInput
            ref={props.inputRef}
            defaultValue={props.value}
            onTextChanged={(change) => props.onChange?.(change.text)}
            layout={{ flex: 1, height: 32 }}
          />
        ) : (
          <Text fontSize={14} color={theme.foreground} numberOfLines={2} layout={{ flex: 1 }}>
            {props.value}
          </Text>
        )}
      </View>
    </View>
  );
}

function attachmentResource(attachment: Attachment) {
  return {
    _tag: "attachment",
    attachmentId: attachment.id,
    fileName: attachment.name,
    mimeType: attachment.mimeType,
    disposition: "inline",
  } as const;
}

function AttachmentTile(props: {
  readonly threadRef: ScopedThreadRef;
  readonly attachment: Attachment;
  readonly onRemove: (() => void) | undefined;
}) {
  const theme = useTheme();
  const m = useMessages();
  const locale = useFormattingLocale();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const { attachment } = props;
  const state = useAssetUrlState(props.threadRef.environmentId, attachmentResource(attachment));
  const url = state._tag === "Success" ? state.url : null;
  const isImage = isImageAttachment(attachment);
  const isPdf = !isImage && attachment.mimeType === "application/pdf";
  const thumb = { width: TILE_WIDTH, height: THUMB_HEIGHT };
  return (
    <View layout={{ width: TILE_WIDTH, height: TILE_HEIGHT, gap: 4 }}>
      <View
        layout={{ ...thumb, alignItems: "center", justifyContent: "center", overflow: "hidden" }}
        style={{ background: theme.card, cornerRadius: 12 }}
      >
        {url !== null && isImage ? (
          <Image image={imageLoaderFor(url)} resizeMode="cover" layout={thumb} />
        ) : url !== null && isPdf ? (
          <View layout={thumb}>
            <PdfFilePreview url={url} />
          </View>
        ) : (
          <Icon name="doc" size={24} color={theme.iconSubtle} />
        )}
      </View>
      <Text fontSize={12} fontWeight="medium" color={theme.foreground} numberOfLines={1}>
        {attachment.name}
      </Text>
      <Text fontSize={11} color={theme.muted} numberOfLines={1}>
        {formatAttachmentSize(attachment.sizeBytes, m, locale)}
      </Text>
      {/* Over the thumbnail, so the PDF view does not take the tap. */}
      <Pressable
        onPress={() => openAttachment(navigation, props.threadRef, attachment)}
        layout={{ position: "absolute", top: 0, left: 0, ...thumb }}
      />
      {props.onRemove ? (
        <Pressable
          onPress={props.onRemove}
          layout={{
            position: "absolute",
            top: 4,
            right: 4,
            width: 24,
            height: 24,
            alignItems: "center",
            justifyContent: "center",
          }}
          style={{ background: theme.foreground, cornerRadius: 12 }}
        >
          <Icon name="xmark" size={10} color={theme.screen} />
        </Pressable>
      ) : null}
    </View>
  );
}
