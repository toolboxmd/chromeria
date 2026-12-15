import { formatAttachmentSize } from "@t3tools/client-runtime/state/attachments";
import {
  outboundMessageDisplay,
  type OutboundMailFailure,
} from "@t3tools/client-runtime/promachos/items";
import type {
  EnvironmentId,
  OutboundMailEnvelope,
  OutboundMessage,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { imageMimeType } from "@t3tools/shared/image";
import { Image as ExpoImage } from "expo-image";
import { useGT, useMessages } from "gt-react-native";
import { use, useState } from "react";
import { Pressable, ScrollView, View } from "react-native";

import { PdfPreview } from "../../components/PdfPreview";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput as TextInput } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import type { FilePreviewSource } from "../../components/ui/FilePreviewModal";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { assetImageSource } from "../../lib/assetImageSource";
import { remoteAttachmentImageSource } from "../../lib/filePreviewGallery";
import { isPdfFile } from "../../lib/filePreview";
import { useAssetUrl } from "../../state/assets";
import { feedRowClassName, PromachosChatContext } from "../promachos/PromachosBubbles";
import { useOutboundMail } from "./useOutboundMail";

type Attachment = OutboundMailEnvelope["attachments"][number];

const MAIL_BLUE = "#1A7CF5";
const TILE_WIDTH = 104;
const TILE_HEIGHT = 128;
const THUMB_HEIGHT = 84;

function useStatusLabel(status: OutboundMessage["status"]) {
  const gt = useGT();
  switch (status) {
    case "draft":
      return gt({ context: "mail status" })`Draft`;
    case "sending":
      return gt({ context: "mail status" })`Sending`;
    case "sent":
      return gt({ context: "mail status" })`Sent`;
    case "failed":
      return gt({ context: "mail status" })`Failed`;
    case "discarded":
      return gt({ context: "mail status" })`Discarded`;
    case "replaced":
      return gt({ context: "mail status" })`Replaced`;
  }
}

function useFailureText(failure: OutboundMailFailure | null) {
  const gt = useGT();
  if (failure === null) return null;
  switch (failure.kind) {
    case "unauthorized":
      return gt`You don't have permission to change this mail.`;
    case "not_found":
      return gt`This mail is no longer available.`;
    case "conflict":
      return gt`This mail changed on another device.`;
    case "invalid":
    case "unavailable":
      return failure.message || gt`The mail could not be updated.`;
  }
}

/** The app-style mail mark: a white envelope on a blue rounded square. */
function MailMark() {
  return (
    <View
      className="items-center justify-center rounded-[8px]"
      style={{ width: 30, height: 30, backgroundColor: MAIL_BLUE }}
    >
      <SymbolView name="envelope.fill" size={16} tintColor="#FFFFFF" type="monochrome" />
    </View>
  );
}

function StatusPill(props: {
  readonly label: string;
  readonly tone: "draft" | "danger" | "muted";
}) {
  const className =
    props.tone === "danger"
      ? "bg-danger/15 text-danger-foreground"
      : props.tone === "draft"
        ? "bg-primary/15 text-primary-text"
        : "bg-subtle text-foreground-muted";
  const [background, color] = className.split(" ");
  return (
    <View className={`rounded-full px-2 py-0.5 ${background}`}>
      <Text className={`font-t3-medium text-2xs ${color}`}>{props.label}</Text>
    </View>
  );
}

export function OutboundMailCard(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly itemId: TurnItemId;
  readonly message: OutboundMessage;
  readonly onPressPreview: (source: FilePreviewSource) => void;
}) {
  const gt = useGT();
  const promachos = use(PromachosChatContext);
  const { draft, state } = useOutboundMail({
    environmentId: props.environmentId,
    threadId: props.threadId,
    itemId: props.itemId,
    initial: props.message,
  });
  const { message, fields } = state;
  const statusLabel = useStatusLabel(message.status);
  const display = outboundMessageDisplay(message, { mail: gt`Mail`, status: statusLabel });
  const failureText = useFailureText(state.failure);
  // Expansion follows the status until the user toggles it for that status.
  const [toggled, setToggled] = useState<{ status: string; expanded: boolean } | null>(null);
  const expanded = toggled?.status === message.status ? toggled.expanded : !display.collapsed;
  const [editing, setEditing] = useState(false);
  const isEditing = editing && display.editable && state.pending === null;
  const attachments = message.envelope.attachments.filter((file) =>
    fields.attachmentIds.includes(file.id),
  );
  const toggle = () => setToggled({ status: message.status, expanded: !expanded });
  const tone =
    message.status === "failed" ? "danger" : display.editable ? "draft" : ("muted" as const);

  const rowClass = feedRowClassName(
    promachos,
    "mb-3",
    "overflow-hidden rounded-[20px] border border-border bg-card-alt",
  );

  if (!expanded) {
    return (
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: false }}
        accessibilityLabel={display.summary}
        onPress={toggle}
        className={`${rowClass} min-h-12 flex-row items-center gap-2.5 px-3 py-2.5`}
        style={display.editable || message.status === "sent" ? undefined : { opacity: 0.7 }}
      >
        <MailMark />
        <Text className="flex-1 font-sans text-sm text-foreground" numberOfLines={1}>
          {display.summary}
        </Text>
        <SymbolView
          name="chevron.down"
          size={12}
          tintColorClassName="accent-foreground-muted"
          type="monochrome"
        />
      </Pressable>
    );
  }

  return (
    <View className={rowClass}>
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded: true }}
        onPress={toggle}
        className="min-h-12 flex-row items-center gap-2.5 px-3 py-2.5"
      >
        <MailMark />
        <Text className="font-t3-bold text-base text-foreground">{gt`Mail`}</Text>
        <StatusPill label={display.label} tone={tone} />
        <Text className="flex-1 font-sans text-sm text-foreground-muted" numberOfLines={1}>
          {fields.to}
        </Text>
        {attachments.length > 0 ? (
          <View className="flex-row items-center gap-0.5">
            <SymbolView
              name="paperclip"
              size={12}
              tintColorClassName="accent-foreground-muted"
              type="monochrome"
            />
            <Text className="font-sans text-xs text-foreground-muted">{attachments.length}</Text>
          </View>
        ) : null}
        <SymbolView
          name="chevron.up"
          size={12}
          tintColorClassName="accent-foreground-muted"
          type="monochrome"
        />
      </Pressable>
      <View className="gap-3 px-4 pb-4">
        {isEditing ? (
          <TextInput
            accessibilityLabel={gt`Subject`}
            defaultValue={fields.subject}
            placeholder={gt`Subject`}
            className="font-t3-semibold text-foreground"
            style={{ fontSize: 19, lineHeight: 24 }}
            onChangeText={(subject) => draft.edit({ ...draft.state().fields, subject })}
          />
        ) : (
          <Text
            selectable
            className="font-t3-semibold text-foreground"
            style={{ fontSize: 19, lineHeight: 24 }}
          >
            {fields.subject}
          </Text>
        )}
        <View>
          <HeaderRow label={gt({ context: "mail sender" })`From`} value={message.envelope.from} />
          <HeaderRow
            label={gt({ context: "mail recipient" })`To`}
            value={fields.to}
            input={
              isEditing
                ? (to) => draft.edit({ ...draft.state().fields, to: to.replace(/[\r\n]/g, "") })
                : undefined
            }
          />
          {message.envelope.cc ? (
            <HeaderRow
              label={gt({ context: "mail copy recipients" })`Cc`}
              value={message.envelope.cc}
            />
          ) : null}
        </View>
        {isEditing ? (
          <TextInput
            accessibilityLabel={gt`Message`}
            defaultValue={fields.body}
            multiline
            scrollEnabled
            textAlignVertical="top"
            className="font-sans text-base leading-6 text-foreground"
            style={{ maxHeight: 260 }}
            onChangeText={(body) => draft.edit({ ...draft.state().fields, body })}
          />
        ) : (
          <Text selectable className="font-sans text-base leading-6 text-foreground">
            {fields.body}
          </Text>
        )}
        {attachments.length > 0 ? (
          <ScrollView
            horizontal
            showsHorizontalScrollIndicator={false}
            contentContainerStyle={{ gap: 8 }}
          >
            {attachments.map((attachment) => (
              <AttachmentTile
                key={attachment.id}
                environmentId={props.environmentId}
                attachment={attachment}
                onPressPreview={props.onPressPreview}
                onRemove={
                  isEditing
                    ? () =>
                        draft.edit({
                          ...draft.state().fields,
                          attachmentIds: draft
                            .state()
                            .fields.attachmentIds.filter((id) => id !== attachment.id),
                        })
                    : undefined
                }
              />
            ))}
          </ScrollView>
        ) : null}
        {display.error !== null ? (
          <Text accessibilityRole="alert" className="font-sans text-sm text-danger-foreground">
            {display.error}
          </Text>
        ) : null}
        {state.conflict ? (
          <Text className="font-sans text-sm text-foreground-muted">
            {gt`This mail changed on another device. Your edits are kept here.`}
          </Text>
        ) : null}
        {failureText !== null && !state.conflict ? (
          <Text accessibilityRole="alert" className="font-sans text-sm text-danger-foreground">
            {failureText}
          </Text>
        ) : null}
        {display.editable && !isEditing && message.chips.length > 0 ? (
          <View className="flex-row flex-wrap gap-2">
            {message.chips.map((chip) => (
              <Pressable
                key={chip}
                accessibilityRole="button"
                disabled={state.pending !== null}
                onPress={() => void draft.chip(chip)}
                className="min-h-9 justify-center rounded-full border border-border px-3.5 active:bg-subtle disabled:opacity-40"
              >
                <Text className="font-sans text-sm text-foreground">{chip}</Text>
              </Pressable>
            ))}
          </View>
        ) : null}
        {display.editable ? (
          <View className="flex-row items-center gap-2">
            <View className="flex-1">
              <Button
                label={gt({ context: "verb, sends the mail" })`Send`}
                tone="primary"
                fullWidth
                loading={state.pending === "send"}
                disabled={state.pending !== null || fields.to.trim() === ""}
                onPress={() => {
                  setEditing(false);
                  void draft.send();
                }}
              />
            </View>
            <Button
              label={isEditing ? gt`Done` : gt({ context: "verb, edits the mail" })`Edit`}
              tone="secondary"
              disabled={state.pending !== null}
              onPress={() => setEditing(!isEditing)}
            />
          </View>
        ) : null}
        {isEditing ? (
          <Text className="font-sans text-xs text-foreground-muted">
            {state.saving || state.unsaved ? gt`Saving…` : gt`Saved`}
          </Text>
        ) : null}
      </View>
    </View>
  );
}

function HeaderRow(props: {
  readonly label: string;
  readonly value: string;
  readonly input?: ((value: string) => void) | undefined;
}) {
  return (
    <View className="min-h-10 flex-row items-center gap-3 border-t border-border py-2">
      <Text className="w-12 font-sans text-sm text-foreground-muted">{props.label}</Text>
      {props.input ? (
        <TextInput
          accessibilityLabel={props.label}
          defaultValue={props.value}
          autoCapitalize="none"
          autoCorrect={false}
          keyboardType="email-address"
          className="flex-1 font-sans text-sm text-foreground"
          onChangeText={props.input}
        />
      ) : (
        <Text selectable className="flex-1 font-sans text-sm text-foreground" numberOfLines={2}>
          {props.value}
        </Text>
      )}
    </View>
  );
}

function AttachmentTile(props: {
  readonly environmentId: EnvironmentId;
  readonly attachment: Attachment;
  readonly onPressPreview: (source: FilePreviewSource) => void;
  readonly onRemove: (() => void) | undefined;
}) {
  const gt = useGT();
  const messages = useMessages();
  const locale = useFormattingLocale();
  const { attachment } = props;
  const resource = {
    _tag: "attachment",
    attachmentId: attachment.id,
    fileName: attachment.name,
    mimeType: attachment.mimeType,
    disposition: "inline",
  } as const;
  const uri = useAssetUrl(props.environmentId, resource);
  const isImage = attachment.type === "image" || imageMimeType(attachment) !== null;
  const isPdf = !isImage && isPdfFile(attachment);
  const open = () => {
    if (isImage) {
      props.onPressPreview(
        remoteAttachmentImageSource(props.environmentId, attachment.id, attachment),
      );
    } else if (isPdf) {
      props.onPressPreview({
        kind: "pdf",
        name: attachment.name,
        environmentId: props.environmentId,
        resource: { ...resource, mimeType: "application/pdf" },
      });
    }
  };
  return (
    <View style={{ width: TILE_WIDTH, height: TILE_HEIGHT }}>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel={gt`Open ${{ name: attachment.name }}`}
        onPress={open}
        className="flex-1 gap-1"
      >
        <View
          className="items-center justify-center overflow-hidden rounded-xl border border-border bg-card"
          style={{ height: THUMB_HEIGHT }}
        >
          {uri !== null && isImage ? (
            <ExpoImage
              source={assetImageSource(props.environmentId, resource, uri)}
              contentFit="cover"
              style={{ width: TILE_WIDTH, height: THUMB_HEIGHT }}
            />
          ) : uri !== null && isPdf ? (
            <View pointerEvents="none" style={{ width: TILE_WIDTH, height: THUMB_HEIGHT }}>
              <PdfPreview uri={uri} />
            </View>
          ) : (
            <SymbolView
              name="doc"
              size={24}
              tintColorClassName="accent-foreground-muted"
              type="monochrome"
            />
          )}
        </View>
        <Text className="font-t3-medium text-xs text-foreground" numberOfLines={1}>
          {attachment.name}
        </Text>
        <Text className="font-sans text-2xs text-foreground-muted" numberOfLines={1}>
          {formatAttachmentSize(attachment.sizeBytes, messages, locale)}
        </Text>
      </Pressable>
      {props.onRemove ? (
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={gt`Remove ${{ name: attachment.name }}`}
          hitSlop={8}
          onPress={props.onRemove}
          className="absolute right-1 top-1 h-6 w-6 items-center justify-center rounded-full bg-foreground"
        >
          <SymbolView name="xmark" size={10} tintColorClassName="accent-screen" type="monochrome" />
        </Pressable>
      ) : null}
    </View>
  );
}
