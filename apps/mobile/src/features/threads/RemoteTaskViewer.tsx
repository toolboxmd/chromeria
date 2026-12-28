import {
  EMPTY_REMOTE_TASK_REACHABILITY_ATOM,
  remoteTaskReachabilityKey,
  resolveRemoteTaskUnreachable,
} from "@t3tools/client-runtime/state/remote-tasks";
import { RemotePendingRequest } from "./RemotePendingRequest";
import { useAtom, useAtomRefresh, useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import type { PeerTaskResource } from "@t3tools/contracts/peerTask";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { T, useGT, Var } from "gt-react-native";
import { useEffect, useRef, useState } from "react";
import { ScrollView, View } from "react-native";
import * as Crypto from "expo-crypto";
import { Sheet } from "../../components/ui/Sheet";
import { RequestActionButton } from "./RequestActionButton";
import { AppText as Text } from "../../components/ui/AppText";
import { remoteTasks } from "../../state/remote-tasks";
import { useAtomCommand } from "../../state/use-atom-command";

export function RemoteTaskViewer(props: {
  environmentId: EnvironmentId;
  task: Pick<OrchestrationV2Subagent, "id" | "threadId" | "title" | "result" | "remoteChild">;
  onClose: () => void;
}) {
  const gt = useGT();
  const [after, setAfter] = useState(0);
  const [showDetails, setShowDetails] = useState(false);
  const [resource, setResource] = useState<PeerTaskResource | undefined>(undefined);
  const [textOffset, setTextOffset] = useState(0);
  const [refreshSignal, setRefreshSignal] = useState(0);
  const query = remoteTasks.view({
    environmentId: props.environmentId,
    input: {
      parentThreadId: props.task.threadId,
      taskId: props.task.id,
      after,
      textOffset,
      ...(resource === undefined ? {} : { resource }),
    },
  });
  const result = useAtomValue(query);
  const refresh = useAtomRefresh(query);
  const hasSharedReachability = remoteTasks.reachability !== undefined;
  const reachabilityAtom =
    remoteTasks.reachability?.(remoteTaskReachabilityKey(props.environmentId, props.task)) ??
    EMPTY_REMOTE_TASK_REACHABILITY_ATOM;
  const [liveReachability, setLiveReachability] = useAtom(reachabilityAtom);
  const stop = useAtomCommand(remoteTasks.stop);
  const mayStop = useAtomValue(remoteTasks.stop.permissionAtom(props.environmentId));
  const observedSequence = props.task.remoteChild?.snapshot?.sequence;
  const availability = props.task.remoteChild?.availability;
  const previousSequenceRef = useRef(observedSequence);
  const previousAvailabilityRef = useRef(availability);
  const invalidatedResultRef = useRef<typeof result | null>(null);
  const lastReportedResultRef = useRef<typeof result | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Refresh the remote RPC read when persisted observation sequence or availability changes.
  useEffect(() => {
    const availabilityChanged = previousAvailabilityRef.current !== availability;
    const sequenceChanged = previousSequenceRef.current !== observedSequence;
    previousAvailabilityRef.current = availability;
    previousSequenceRef.current = observedSequence;
    if (availabilityChanged) {
      invalidatedResultRef.current = result;
      lastReportedResultRef.current = null;
      refresh();
      return;
    }
    if (sequenceChanged && observedSequence !== undefined) refresh();
  }, [observedSequence, availability, refresh, result]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Publish settled view reachability so pill, viewer header, and request cards agree.
  useEffect(() => {
    if (!hasSharedReachability) return;
    if (result.waiting || result === invalidatedResultRef.current) return;
    if (result === lastReportedResultRef.current) return;
    if (AsyncResult.isSuccess(result)) {
      invalidatedResultRef.current = null;
      lastReportedResultRef.current = result;
      if (
        liveReachability !== null &&
        liveReachability.availability === availability &&
        liveReachability.reachable === true
      ) {
        return;
      }
      setLiveReachability({ availability, reachable: true });
    } else if (AsyncResult.isFailure(result)) {
      invalidatedResultRef.current = null;
      lastReportedResultRef.current = result;
      if (
        liveReachability !== null &&
        liveReachability.availability === availability &&
        liveReachability.reachable === false
      ) {
        return;
      }
      setLiveReachability({ availability, reachable: false });
    }
  }, [availability, hasSharedReachability, liveReachability, result, setLiveReachability]);
  const view = AsyncResult.isSuccess(result) ? result.value : null;
  const destinationLabel = props.task.remoteChild?.label ?? gt`Remote environment`;
  const viaDestination = gt`via ${{ label: destinationLabel }}`;
  const unreachable = resolveRemoteTaskUnreachable(props.task, liveReachability);
  const availabilityLabel =
    availability === "unsupported"
      ? gt({ context: "remote availability" })`unsupported`
      : availability === "lost"
        ? gt({ context: "remote availability" })`lost`
        : !unreachable
          ? gt({ context: "remote availability" })`current`
          : gt({ context: "remote availability" })`unreachable`;
  const displayedRequests = (
    view?.snapshot.requests ??
    props.task.remoteChild?.snapshot?.requests ??
    []
  ).filter((request) => request.kind !== "auth_refresh" && request.kind !== "dynamic_tool_call");
  return (
    <Sheet
      title={view?.snapshot.title ?? props.task.title ?? gt`Remote delegated task`}
      onClose={props.onClose}
    >
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        contentContainerClassName="gap-4 px-5 pb-6"
      >
        <Text>
          {resource ? viaDestination : destinationLabel} · {availabilityLabel}
          {view?.snapshot.workState
            ? ` · ${view.snapshot.workState.replaceAll("_", " ")}`
            : unreachable
              ? ""
              : ` · ${gt`Loading`}`}
        </Text>
        {props.task.remoteChild?.stop ? (
          <Text>
            <T>
              Stop: <Var>{props.task.remoteChild.stop.state.replaceAll("_", " ")}</Var>
            </T>
          </Text>
        ) : null}
        {AsyncResult.isFailure(result) && unreachable ? (
          <Text accessibilityRole="alert" className="text-danger">
            <T>Remote work is unavailable. The last observation may be stale. Refresh to retry.</T>
          </Text>
        ) : null}
        {displayedRequests.map((request) => (
          <RemotePendingRequest
            key={`${request.environmentId}:${request.threadId}:${request.requestId}:${request.revision}`}
            environmentId={props.environmentId}
            task={props.task}
            destinationLabel={
              request.environmentId === props.task.remoteChild?.environmentId
                ? destinationLabel
                : viaDestination
            }
            request={request}
            availability={availability}
            unreachable={unreachable}
            refreshSignal={refreshSignal}
            onRefresh={refresh}
            onResolved={refresh}
          />
        ))}
        <View className="gap-2 rounded-xl border border-border-subtle bg-grouped-card p-4">
          <Text className="font-t3-bold">
            <T>Original result</T>
          </Text>
          <Text selectable>
            {props.task.result ?? gt({ context: "result not received yet" })`Pending`}
          </Text>
        </View>
        {props.task.remoteChild?.latestResult ? (
          <Text selectable>
            <T>
              Latest received result (<Var>{props.task.remoteChild.latestResult.status}</Var>):{" "}
              <Var>{props.task.remoteChild.latestResult.text}</Var>
            </T>
          </Text>
        ) : null}
        {view ? (
          <>
            <Text>
              {gt`${{ pending: String(view.snapshot.pendingChildren) }} pending children · ${{ queued: String(view.snapshot.queuedRuns) }} queued runs · ${{ requests: String(view.snapshot.requestCount) }} pending requests`}
              {view.snapshot.recoveryWaiting ? ` · ${gt`Waiting for recovery`}` : ""}
              {view.snapshot.incomplete ? ` · ${gt`Partial observation`}` : ""}
            </Text>
            <RequestActionButton
              tone="secondary"
              label={showDetails ? gt`Hide task details` : gt`Task details`}
              accessibilityState={{ expanded: showDetails }}
              onPress={() => setShowDetails(!showDetails)}
            />
            {showDetails ? (
              <View className="gap-1">
                <Text selectable>
                  <T>
                    Environment: <Var>{view.environmentId}</Var>
                  </T>
                </Text>
                <Text selectable>
                  <T>
                    Thread: <Var>{view.threadId}</Var>
                  </T>
                </Text>
                <Text>
                  <T>
                    Observed: <Var>{view.snapshot.observedAt}</Var>
                  </T>
                </Text>
                {props.task.remoteChild?.latestResult ? (
                  <Text selectable>
                    <T>
                      Latest run: <Var>{props.task.remoteChild.latestResult.runId}</Var>
                    </T>
                  </Text>
                ) : null}
              </View>
            ) : null}
            {resource ? (
              <RequestActionButton
                tone="secondary"
                label={gt`Back to delegated thread`}
                onPress={() => {
                  setResource(undefined);
                  setAfter(0);
                  setTextOffset(0);
                }}
              />
            ) : null}
            {view.childrenTruncated ? (
              <Text>
                <T>Showing the first 100 nested tasks.</T>
              </Text>
            ) : null}
            {view.children.map((child) => (
              <View
                key={child.taskId}
                className="gap-3 rounded-xl border border-border-subtle bg-grouped-card p-4"
              >
                <Text>
                  {child.title ?? gt`Nested task`} · {child.status}
                </Text>
                {child.threadId !== null && child.environmentId === view.environmentId ? (
                  <RequestActionButton
                    tone="secondary"
                    label={gt`Open nested work`}
                    onPress={() => {
                      setResource({
                        environmentId: child.environmentId,
                        threadId: child.threadId!,
                      });
                      setAfter(0);
                      setTextOffset(0);
                    }}
                  />
                ) : null}
              </View>
            ))}
            {view.messages.map((message) => (
              <View key={message.id} className="gap-2">
                <Text>{message.role}</Text>
                <Text selectable>{message.text}</Text>
              </View>
            ))}
            {view.nextCursor !== null ? (
              <RequestActionButton
                tone="secondary"
                label={gt`Next messages`}
                onPress={() => {
                  setAfter(view.nextCursor!);
                  setTextOffset(view.nextTextOffset ?? 0);
                }}
              />
            ) : null}
          </>
        ) : null}
        <View className="gap-3 pt-2">
          <RequestActionButton
            tone="secondary"
            label={gt`Refresh`}
            onPress={() => {
              setAfter(0);
              setTextOffset(0);
              setRefreshSignal((count) => count + 1);
              refresh();
            }}
          />
          <RequestActionButton
            tone="danger"
            label={gt`Stop remote work`}
            disabled={!mayStop}
            onPress={() =>
              void stop({
                environmentId: props.environmentId,
                input: {
                  parentThreadId: props.task.threadId,
                  taskId: props.task.id,
                  clientRequestId: Crypto.randomUUID(),
                },
              })
            }
          />
        </View>
      </ScrollView>
    </Sheet>
  );
}
