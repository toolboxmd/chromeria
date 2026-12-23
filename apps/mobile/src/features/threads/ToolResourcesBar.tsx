import { RegistryContext } from "@effect/atom-react";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { createSavedBrowserTabJudge, type ToolResource } from "@t3tools/shared/toolOutput";
import { useGT } from "gt-react-native";
import { useContext, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Platform, Pressable, ScrollView, View } from "react-native";
import { SafeAreaView } from "react-native-safe-area-context";

import { AppText } from "../../components/ui/AppText";
import * as Dialog from "../../components/ui/Dialog";
import { downloadAndShareAttachment } from "../../lib/attachmentDownload";
import { useRefreshAssetUrl } from "../../state/assets";
import { previewEnvironment } from "../../state/preview";

const savedTabs = createSavedBrowserTabJudge();

function toolResourceKey(item: ToolResource): string {
  if ("_tag" in item) {
    return item._tag === "peer-attachment"
      ? `peer:${item.reference.environmentId}:${item.reference.attachmentId}:${item.reference.digest}`
      : `download:${item.resource.environmentId}:${item.resource.threadId}:${item.resource.tabId}:${item.digest}:${item.name}`;
  }
  return item.type === "device"
    ? `device:${item.hostId}:${item.deviceId}`
    : `preview:${item.environmentId}:${item.threadId}:${item.tabId}:${item.serverEpoch}`;
}

/** The thread's resources from tool results, without browser tabs from an ended server run. */
export function ToolResourcesBar(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly resources: ReadonlyArray<ToolResource>;
  readonly list: { readonly serverEpoch: string | null; readonly listSeq: number };
  readonly onOpen: (resource: Exclude<ToolResource, { _tag: string }>) => void;
}) {
  const gt = useGT();
  // Refresh without mounting: only a list the thread already keeps live is asked again.
  const registry = useContext(RegistryContext);
  const { environmentId, threadId } = props;
  const { shown, unconfirmedAtListSeq } = savedTabs.judge(props.resources, {
    environmentId,
    threadId,
    ...props.list,
  });
  const { serverEpoch, listSeq } = props.list;
  // Committed renders only, so an abandoned render keeps nothing: hold the thread, then record.
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- holds the thread's first-read memory while this bar is committed
  useLayoutEffect(() => savedTabs.retain({ environmentId, threadId }), [environmentId, threadId]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- records first reads in the judge's module memory at commit
  useLayoutEffect(() => {
    savedTabs.record(props.resources, { environmentId, threadId, serverEpoch, listSeq });
  }, [props.resources, environmentId, threadId, serverEpoch, listSeq]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- asks the server for one newer tab list, the only way to tell an ended run from a newer one
  useEffect(() => {
    if (
      unconfirmedAtListSeq !== null &&
      savedTabs.claimRefresh({ environmentId, threadId }, unconfirmedAtListSeq)
    )
      registry.refresh(previewEnvironment.list({ environmentId, input: { threadId } }));
  }, [unconfirmedAtListSeq, environmentId, threadId, registry]);
  if (shown.length === 0) return null;
  return (
    <SafeAreaView edges={Platform.OS === "ios" ? ["top"] : []} style={{ flexShrink: 0 }}>
      <View className="h-12 shrink-0 border-b border-secondary-border">
        <ScrollView
          horizontal
          accessibilityLabel={gt`Resources returned by tools`}
          showsHorizontalScrollIndicator={false}
        >
          {shown.map((item) =>
            "_tag" in item ? (
              <ToolArtifactButton
                key={toolResourceKey(item)}
                environmentId={props.environmentId}
                resource={item}
              />
            ) : (
              <Pressable
                key={toolResourceKey(item)}
                accessibilityRole="button"
                onPress={() => props.onOpen(item)}
                className="px-3 py-2"
              >
                <AppText>{item.type === "device" ? gt`View device` : gt`View browser`}</AppText>
              </Pressable>
            ),
          )}
        </ScrollView>
      </View>
    </SafeAreaView>
  );
}

function ToolArtifactButton({
  environmentId,
  resource,
}: {
  readonly environmentId: EnvironmentId;
  readonly resource: Extract<ToolResource, { _tag: string }>;
}) {
  const gt = useGT();
  const reference = resource._tag === "peer-attachment" ? resource.reference : resource;
  const operation = useRef<AbortController | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Abort the native artifact download when its button unmounts.
  useEffect(() => () => operation.current?.abort(), []);
  const refresh = useRefreshAssetUrl(environmentId, resource);
  const [pending, setPending] = useState(false);
  return (
    <Pressable
      accessibilityRole="button"
      disabled={pending}
      onPress={() => {
        const controller = new AbortController();
        operation.current?.abort();
        operation.current = controller;
        setPending(true);
        void (async () => {
          const url = await refresh();
          if (controller.signal.aborted) return;
          if (url === null)
            throw new Error(gt`This artifact is unavailable to the current connection.`);
          await downloadAndShareAttachment({
            url,
            attachment: { name: reference.name, mimeType: reference.mimeType },
            signal: controller.signal,
          });
        })()
          .catch((error: unknown) => {
            if (!controller.signal.aborted)
              Dialog.alert(
                gt`Could not save artifact`,
                error instanceof Error ? error.message : gt`The artifact is unavailable.`,
              );
          })
          .finally(() => {
            if (operation.current === controller) {
              operation.current = null;
              setPending(false);
            }
          });
      }}
      className="px-3 py-2"
    >
      <AppText numberOfLines={1}>
        {pending ? gt`Saving…` : gt`Save ${{ name: reference.name }}`}
      </AppText>
    </Pressable>
  );
}
