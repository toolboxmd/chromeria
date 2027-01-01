import {
  outboundMessageDisplay,
  type OutboundMailFailure,
} from "@t3tools/client-runtime/promachos/items";
import type { EnvironmentId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OutboundMessage } from "@t3tools/contracts/outboundMessage";
import { useGT } from "gt-react-native";
import { use, useState } from "react";
import { Pressable, ScrollView, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput as TextInput } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import type { FilePreviewSource } from "../../components/ui/FilePreviewModal";
import { feedRowClassName, PromachosChatContext } from "../promachos/PromachosBubbles";
import { AttachmentTile, HeaderRow, MailMark, StatusPill } from "./MailCardParts";
import { useOutboundMail } from "./useOutboundMail";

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
