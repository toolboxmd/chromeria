import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { createSavedBrowserTabJudge, type ToolResource } from "@t3tools/shared/toolOutput";
import { T, useGT } from "gt-react";
import * as Atom from "effect/reactivity/Atom";
import { useContext, useEffect, useLayoutEffect, useState } from "react";

import { useAssetUrlRefresh } from "../../assets/assetUrls";
import { previewStateAtom } from "../../previewStateStore";
import { previewEnvironment } from "../../state/preview";
import { useRightPanelStore } from "../../rightPanelStore";
import { Button } from "../ui/button";

interface ServerList {
  readonly serverEpoch: string | null;
  readonly listSeq: number;
}

// Only the epoch and receive order, so links skip each tab's navigation updates.
const serverListAtom = Atom.family((threadKey: string) =>
  Atom.make((get): ServerList => {
    const { serverEpoch, listSeq } = get(previewStateAtom(threadKey));
    return { serverEpoch, listSeq };
  }).pipe(
    Atom.withEquality(
      (previous: ServerList, next: ServerList) =>
        previous.serverEpoch === next.serverEpoch && previous.listSeq === next.listSeq,
    ),
  ),
);

const savedTabs = createSavedBrowserTabJudge();

/** Links for a tool call's resources, without browser tabs from an ended server run. */
export function ToolResourceLinks({
  resources,
  threadRef,
}: {
  resources: ReadonlyArray<ToolResource>;
  threadRef: ScopedThreadRef;
}) {
  const serverList = useAtomValue(serverListAtom(scopedThreadKey(threadRef)));
  // Refresh without mounting: only a list the thread's preview sync keeps live is asked again.
  const registry = useContext(RegistryContext);
  const { shown, unconfirmedAtListSeq } = savedTabs.judge(resources, {
    environmentId: threadRef.environmentId,
    threadId: threadRef.threadId,
    ...serverList,
  });
  const { environmentId, threadId } = threadRef;
  const { serverEpoch, listSeq } = serverList;
  // Committed renders only, so an abandoned render keeps nothing: hold the thread, then record.
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- holds the thread's first-read memory while a row is committed
  useLayoutEffect(() => savedTabs.retain({ environmentId, threadId }), [environmentId, threadId]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- records first reads in the judge's module memory at commit
  useLayoutEffect(() => {
    savedTabs.record(resources, { environmentId, threadId, serverEpoch, listSeq });
  }, [resources, environmentId, threadId, serverEpoch, listSeq]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- asks the server for one newer tab list, the only way to tell an ended run from a newer one; rows of a thread share it
  useEffect(() => {
    if (unconfirmedAtListSeq !== null && savedTabs.claimRefresh(threadRef, unconfirmedAtListSeq))
      registry.refresh(
        previewEnvironment.list({
          environmentId: threadRef.environmentId,
          input: { threadId: threadRef.threadId },
        }),
      );
  }, [unconfirmedAtListSeq, threadRef, registry]);
  if (shown.length === 0) return null;
  return (
    <div className="flex flex-wrap gap-2 px-7 py-1">
      {shown.map((resource) => (
        <ToolResourceLink
          key={JSON.stringify(resource)}
          resource={resource}
          threadRef={threadRef}
        />
      ))}
    </div>
  );
}

function ToolResourceLink({
  resource,
  threadRef,
}: {
  resource: ToolResource;
  threadRef: ScopedThreadRef;
}) {
  if ("_tag" in resource)
    return <QualifiedArtifactLink resource={resource} threadRef={threadRef} />;
  return (
    <Button
      size="xs"
      variant="outline"
      onClick={() => {
        const panels = useRightPanelStore.getState();
        if (resource.type === "device")
          panels.openDevice(threadRef, {
            hostId: resource.hostId,
            deviceId: resource.deviceId,
            platform: resource.platform,
            name: "Device",
            resource,
          });
        else panels.openBrowser(threadRef, resource.tabId, resource);
      }}
    >
      {resource.type === "device" ? <T>View device</T> : <T>View browser</T>}
    </Button>
  );
}
function QualifiedArtifactLink({
  resource,
  threadRef,
}: {
  resource: Extract<ToolResource, { _tag: string }>;
  threadRef: ScopedThreadRef;
}) {
  const gt = useGT();
  const reference = resource._tag === "peer-attachment" ? resource.reference : resource;
  const refresh = useAssetUrlRefresh(threadRef.environmentId, resource);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  return (
    <span>
      <Button
        variant="outline"
        size="xs"
        disabled={pending}
        onClick={() => {
          const view = window.open("about:blank", "_blank");
          if (view) view.opener = null;
          setPending(true);
          setError(null);
          void refresh()
            .then((url) => {
              if (url === null) throw new Error(gt`The file is unavailable.`);
              if (view) view.location.replace(url);
              else {
                const link = document.createElement("a");
                link.href = url;
                link.download = reference.name;
                link.click();
              }
            })
            .catch((cause: unknown) => {
              view?.close();
              setError(cause instanceof Error ? cause.message : gt`The file is unavailable.`);
            })
            .finally(() => setPending(false));
        }}
      >
        {pending ? gt`Opening…` : gt`Open ${{ name: reference.name }}`}
      </Button>
      {error ? (
        <span role="alert" className="ps-2 text-xs text-destructive">
          {error}
        </span>
      ) : null}
    </span>
  );
}
