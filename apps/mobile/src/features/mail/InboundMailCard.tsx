import { inboundMessageDisplay } from "@t3tools/client-runtime/promachos/items";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { InboundMessage } from "@t3tools/contracts/inboundMessage";
import { useGT } from "gt-react-native";
import { use, useState } from "react";
import { Pressable, ScrollView, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import type { FilePreviewSource } from "../../components/ui/FilePreviewModal";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { feedRowClassName, PromachosChatContext } from "../promachos/PromachosBubbles";
import { AttachmentTile, HeaderRow, MailMark, StatusPill } from "./MailCardParts";

const dateFormatCache = new Map<string, Intl.DateTimeFormat>();

function formatReceivedAt(ms: number, locale: string): string {
  let formatter = dateFormatCache.get(locale);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat(locale, {
      dateStyle: "medium",
      timeStyle: "short",
    });
    dateFormatCache.set(locale, formatter);
  }
  return formatter.format(ms);
}

/** A received mail recorded on the thread: collapsed to one line by default, expandable to read in full. */
export function InboundMailCard(props: {
  readonly environmentId: EnvironmentId;
  readonly message: InboundMessage;
  readonly onPressPreview: (source: FilePreviewSource) => void;
}) {
  const gt = useGT();
  const locale = useFormattingLocale();
  const promachos = use(PromachosChatContext);
  const [expanded, setExpanded] = useState(false);

  const { envelope } = props.message;
  const statusLabel = gt({ context: "mail status" })`Received`;
  const display = inboundMessageDisplay(props.message, { mail: gt`Mail`, status: statusLabel });
  const hasSubject = envelope.subject.trim() !== "";
  const parsedMs = envelope.receivedAt !== null ? Date.parse(envelope.receivedAt) : Number.NaN;
  const formattedDate =
    envelope.receivedAt === null
      ? null
      : Number.isNaN(parsedMs)
        ? envelope.receivedAt
        : formatReceivedAt(parsedMs, locale);

  const rowClass = feedRowClassName(
    promachos,
    "mb-3",
    "overflow-hidden rounded-[20px] border border-border bg-card-alt",
  );

  return (
    <View className={rowClass}>
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded }}
        accessibilityLabel={display.summary}
        onPress={() => setExpanded((value) => !value)}
        className="min-h-12 flex-row items-center gap-2.5 px-3 py-2.5"
      >
        <MailMark />
        <StatusPill label={statusLabel} tone="muted" />
        <Text className="flex-1 font-sans text-sm text-foreground" numberOfLines={1}>
          {display.headerDetail}
        </Text>
        {envelope.attachments.length > 0 ? (
          <View className="flex-row items-center gap-0.5">
            <SymbolView
              name="paperclip"
              size={12}
              tintColorClassName="accent-foreground-muted"
              type="monochrome"
            />
            <Text className="font-sans text-xs text-foreground-muted">
              {envelope.attachments.length}
            </Text>
          </View>
        ) : null}
        <SymbolView
          name={expanded ? "chevron.up" : "chevron.down"}
          size={12}
          tintColorClassName="accent-foreground-muted"
          type="monochrome"
        />
      </Pressable>
      {expanded ? (
        <View className="gap-3 px-4 pb-4">
          {hasSubject ? (
            <Text
              selectable
              className="font-t3-semibold text-foreground"
              style={{ fontSize: 19, lineHeight: 24 }}
            >
              {envelope.subject}
            </Text>
          ) : (
            <Text
              selectable
              className="font-t3-semibold text-foreground-muted"
              style={{ fontSize: 19, lineHeight: 24 }}
            >
              {gt`(No subject)`}
            </Text>
          )}
          <View>
            <HeaderRow wrap label={gt({ context: "mail sender" })`From`} value={envelope.from} />
            {envelope.to.trim() !== "" ? (
              <HeaderRow wrap label={gt({ context: "mail recipient" })`To`} value={envelope.to} />
            ) : null}
            {envelope.cc.trim() !== "" ? (
              <HeaderRow
                wrap
                label={gt({ context: "mail copy recipients" })`Cc`}
                value={envelope.cc}
              />
            ) : null}
            {formattedDate !== null ? (
              <HeaderRow
                wrap
                label={gt({ context: "mail received timestamp" })`Date`}
                value={formattedDate}
              />
            ) : null}
          </View>
          <Text selectable className="font-sans text-base leading-6 text-foreground">
            {envelope.body}
          </Text>
          {envelope.attachments.length > 0 ? (
            <ScrollView
              horizontal
              showsHorizontalScrollIndicator={false}
              contentContainerStyle={{ gap: 8 }}
            >
              {envelope.attachments.map((attachment) => (
                <AttachmentTile
                  key={attachment.id}
                  environmentId={props.environmentId}
                  attachment={attachment}
                  onPressPreview={props.onPressPreview}
                  onRemove={undefined}
                />
              ))}
            </ScrollView>
          ) : null}
        </View>
      ) : null}
    </View>
  );
}
