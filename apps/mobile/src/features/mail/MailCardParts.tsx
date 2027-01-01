import { formatAttachmentSize } from "@t3tools/client-runtime/state/attachments";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OutboundMailEnvelope } from "@t3tools/contracts/outboundMessage";
import { imageMimeType } from "@t3tools/shared/image";
import { Image as ExpoImage } from "expo-image";
import { useGT, useMessages } from "gt-react-native";
import { Pressable, View } from "react-native";

import { PdfPreview } from "../../components/PdfPreview";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput as TextInput } from "../../components/ui/AppText";
import type { FilePreviewSource } from "../../components/ui/FilePreviewModal";
import { useFormattingLocale } from "../../i18n/formattingLocale";
import { assetImageSource } from "../../lib/assetImageSource";
import { isPdfFile } from "../../lib/filePreview";
import { remoteAttachmentImageSource } from "../../lib/filePreviewGallery";
import { useAssetUrl } from "../../state/assets";

export type MailAttachment = OutboundMailEnvelope["attachments"][number];

const MAIL_BLUE = "#1A7CF5";
const TILE_WIDTH = 104;
const TILE_HEIGHT = 128;
const THUMB_HEIGHT = 84;

/** The app-style mail mark: a white envelope on a blue rounded square. */
export function MailMark() {
  return (
    <View
      className="items-center justify-center rounded-[8px]"
      style={{ width: 30, height: 30, backgroundColor: MAIL_BLUE }}
    >
      <SymbolView name="envelope.fill" size={16} tintColor="#FFFFFF" type="monochrome" />
    </View>
  );
}

export function StatusPill(props: {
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

export function HeaderRow(props: {
  readonly label: string;
  readonly value: string;
  readonly input?: ((value: string) => void) | undefined;
  readonly wrap?: boolean | undefined;
}) {
  return (
    <View
      className={`min-h-10 flex-row ${props.wrap ? "items-start" : "items-center"} gap-3 border-t border-border py-2`}
    >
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
        <Text
          selectable
          className="flex-1 font-sans text-sm text-foreground"
          numberOfLines={props.wrap ? undefined : 2}
        >
          {props.value}
        </Text>
      )}
    </View>
  );
}

export function AttachmentTile(props: {
  readonly environmentId: EnvironmentId;
  readonly attachment: MailAttachment;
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
    } else {
      props.onPressPreview({
        kind: "document",
        name: attachment.name,
        mimeType: attachment.mimeType,
        environmentId: props.environmentId,
        resource,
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
