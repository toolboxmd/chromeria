import { RequestActionButton } from "./RequestActionButton";
import { AppText as Text, AppTextInput as TextInput } from "../../components/ui/AppText";
import { useAtom, useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  EMPTY_REMOTE_TASK_REACHABILITY_ATOM,
  remoteTaskReachabilityKey,
  resolveRemoteTaskUnreachable,
} from "@t3tools/client-runtime/state/remote-tasks";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useGT } from "gt-react-native";
import { useEffect, useRef, useState } from "react";
import { View } from "react-native";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import type { PeerTaskSnapshot } from "@t3tools/contracts/peerTask";
import type {
  ProviderApprovalDecision,
  ProviderUserInputAnswers,
} from "@t3tools/contracts/providerPolicy";
import { remoteTasks } from "../../state/remote-tasks";
import { useAtomCommand } from "../../state/use-atom-command";
import { randomUUID } from "expo-crypto";

export function RemotePendingRequest(props: {
  environmentId: EnvironmentId;
  task: Pick<OrchestrationV2Subagent, "id" | "threadId">;
  request: PeerTaskSnapshot["requests"][number];
  onResolved: () => void;
  destinationLabel?: string;
  availability?: NonNullable<OrchestrationV2Subagent["remoteChild"]>["availability"];
  unreachable?: boolean;
  onRefresh?: () => void;
  refreshSignal?: number;
}) {
  const gt = useGT();
  const base = {
    parentThreadId: props.task.threadId,
    taskId: props.task.id,
    requestId: props.request.requestId,
    requestTarget: { environmentId: props.request.environmentId, threadId: props.request.threadId },
    requestRoute: props.request.route,
  };
  const query = remoteTasks.readRequest({
    environmentId: props.environmentId,
    input: { ...base, operation: { type: "read" } },
  });
  const result = useAtomValue(query);
  const refresh = useAtomRefresh(query);
  const hasSharedReachability = remoteTasks.reachability !== undefined;
  const reachabilityAtom =
    remoteTasks.reachability?.(remoteTaskReachabilityKey(props.environmentId, props.task)) ??
    EMPTY_REMOTE_TASK_REACHABILITY_ATOM;
  const [liveReachability, setLiveReachability] = useAtom(reachabilityAtom);
  const respond = useAtomCommand(remoteTasks.request);
  const mayRespond = useAtomValue(remoteTasks.request.permissionAtom(props.environmentId));
  const [showDetails, setShowDetails] = useState(false);
  const [answers, setAnswers] = useState<ProviderUserInputAnswers>({});
  const [key, setKey] = useState(randomUUID);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const previousAvailabilityRef = useRef(props.availability);
  const previousRefreshSignalRef = useRef(props.refreshSignal);
  const invalidatedResultRef = useRef<typeof result | null>(null);
  const lastReportedResultRef = useRef<typeof result | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Refresh the live request RPC when persisted availability changes or the parent viewer refreshes.
  useEffect(() => {
    if (
      previousAvailabilityRef.current === props.availability &&
      previousRefreshSignalRef.current === props.refreshSignal
    ) {
      return;
    }
    previousAvailabilityRef.current = props.availability;
    previousRefreshSignalRef.current = props.refreshSignal;
    invalidatedResultRef.current = result;
    lastReportedResultRef.current = null;
    refresh();
  }, [props.availability, props.refreshSignal, refresh, result]);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Share settled live read reachability with the viewer header and mobile pill.
  useEffect(() => {
    if (!hasSharedReachability) return;
    if (result.waiting || result === invalidatedResultRef.current) return;
    if (result === lastReportedResultRef.current) return;
    if (AsyncResult.isSuccess(result) && "kind" in result.value) {
      invalidatedResultRef.current = null;
      lastReportedResultRef.current = result;
      if (
        liveReachability !== null &&
        liveReachability.availability === props.availability &&
        liveReachability.reachable === true
      ) {
        return;
      }
      setLiveReachability({ availability: props.availability, reachable: true });
    } else if (AsyncResult.isFailure(result)) {
      invalidatedResultRef.current = null;
      lastReportedResultRef.current = result;
      if (
        liveReachability !== null &&
        liveReachability.availability === props.availability &&
        liveReachability.reachable === false
      ) {
        return;
      }
      setLiveReachability({ availability: props.availability, reachable: false });
    }
  }, [hasSharedReachability, liveReachability, props.availability, result, setLiveReachability]);
  const content = AsyncResult.isSuccess(result) && "kind" in result.value ? result.value : null;
  const unavailable = content?.responseType === "not_resumable";
  const unreachable =
    props.availability !== undefined
      ? resolveRemoteTaskUnreachable(
          {
            remoteChild: {
              availability: props.availability,
            } as OrchestrationV2Subagent["remoteChild"],
          },
          liveReachability,
        )
      : props.unreachable === true && !(content !== null && !result.waiting);
  const isApproval =
    content !== null ? content.kind === "approval" : props.request.kind !== "user_input";
  const complete =
    content?.kind !== "user-input" ||
    content.questions.every((question) => {
      const answer = answers[question.id] ?? question.initialAnswer;
      return (
        question.required === false ||
        (typeof answer === "string" &&
          (answer.trim().length > 0 ||
            question.options.some((option) => (option.value ?? option.label) === answer))) ||
        (Array.isArray(answer) && answer.length > 0)
      );
    });
  const act = async (type: "respond" | "dismiss", decision?: ProviderApprovalDecision) => {
    if (unreachable || !content || content.revision === undefined || busy) return;
    setBusy(true);
    setError(null);
    const outcome = await respond({
      environmentId: props.environmentId,
      input: {
        ...base,
        operation:
          type === "dismiss"
            ? { type, clientRequestId: key, expectedRevision: content.revision }
            : {
                type,
                clientRequestId: key,
                expectedRevision: content.revision,
                ...(content.kind === "approval"
                  ? { decision }
                  : {
                      answers: Object.fromEntries(
                        content.questions.map((question) => [
                          question.id,
                          answers[question.id] ?? question.initialAnswer ?? "",
                        ]),
                      ),
                    }),
              },
      },
    });
    setBusy(false);
    if (outcome._tag === "Success") props.onResolved();
    else
      setError(
        gt`The response was not confirmed. Refresh to check the request before changing your answer.`,
      );
  };
  return (
    <View
      accessibilityLabel={gt`Remote pending request`}
      className="gap-4 rounded-2xl border border-border-subtle bg-grouped-card p-4"
    >
      <Text className="font-t3-bold text-sm text-foreground-muted">
        {isApproval ? gt`Approval requested` : gt`Question`}
        {props.destinationLabel ? ` · ${props.destinationLabel}` : ""}
      </Text>
      {unreachable ? (
        <Text accessibilityRole="alert" className="text-sm text-danger">
          {gt`Remote environment is unreachable. Refresh when the link recovers to answer this request.`}
        </Text>
      ) : null}
      {unavailable ? (
        <Text accessibilityRole="alert" className="text-sm text-danger">
          {content?.unavailableReason ??
            gt`This request can no longer be answered. Start or continue the task to ask again.`}
        </Text>
      ) : null}
      {!unreachable && AsyncResult.isFailure(result) ? (
        <Text accessibilityRole="alert" className="text-sm text-danger">
          {gt`This request changed or is unavailable. Refresh to check its current state.`}
        </Text>
      ) : null}
      {content?.kind === "user-input"
        ? content.questions.map((question) => {
            const answer = answers[question.id] ?? question.initialAnswer;
            return (
              <View key={question.id} className="gap-3">
                <Text className="font-t3-bold text-base">{question.question}</Text>
                {question.options.length > 0 ? (
                  <Text className="text-xs text-foreground-muted">
                    {question.multiSelect ? gt`Choose any that apply` : gt`Choose one`}
                    {question.required === false ? ` · ${gt`Optional`}` : ""}
                  </Text>
                ) : null}
                {question.options.map((option) => {
                  const value = option.value ?? option.label;
                  const selected = Array.isArray(answer)
                    ? answer.includes(value)
                    : answer === value;
                  return (
                    <View key={option.label} className="gap-1">
                      <RequestActionButton
                        label={option.label}
                        tone={selected ? "primary" : "secondary"}
                        accessibilityState={{ selected }}
                        disabled={busy || !mayRespond || unreachable}
                        onPress={() =>
                          setAnswers((current) => {
                            const previous = current[question.id] ?? question.initialAnswer;
                            const selected = Array.isArray(previous)
                              ? previous.filter(
                                  (entry): entry is string => typeof entry === "string",
                                )
                              : typeof previous === "string" &&
                                  (previous.trim().length > 0 ||
                                    question.options.some(
                                      (option) => (option.value ?? option.label) === previous,
                                    ))
                                ? [previous]
                                : [];
                            return {
                              ...current,
                              [question.id]: question.multiSelect
                                ? selected.includes(value)
                                  ? selected.filter((entry) => entry !== value)
                                  : [...selected, value]
                                : value,
                            };
                          })
                        }
                      />
                      {option.description ? (
                        <Text className="px-1 text-xs text-foreground-muted">
                          {option.description}
                        </Text>
                      ) : null}
                    </View>
                  );
                })}
                {question.allowCustomAnswer !== false ? (
                  <TextInput
                    accessibilityLabel={question.question}
                    placeholder={gt`Your answer`}
                    multiline={question.initialAnswer !== undefined}
                    submitBehavior={question.initialAnswer !== undefined ? "newline" : undefined}
                    value={String(answer ?? "")}
                    onChangeText={(value) =>
                      setAnswers((current) => ({ ...current, [question.id]: value }))
                    }
                    editable={!busy && mayRespond && !unreachable}
                  />
                ) : null}
              </View>
            );
          })
        : null}
      {content?.kind === "approval" ? (
        <View className="gap-3">
          <Text className="font-t3-bold text-base">
            {content.appName ? `${content.appName}: ` : ""}
            {content.prompt ?? content.requestKind}
          </Text>
          {(
            content.options ?? [
              { decision: "accept" as const, label: gt`Approve` },
              { decision: "decline" as const, label: gt`Deny` },
            ]
          ).map((option) => (
            <View key={option.decision} className="gap-1">
              <RequestActionButton
                label={option.label}
                disabled={
                  busy ||
                  !mayRespond ||
                  unreachable ||
                  content.revision === undefined ||
                  unavailable
                }
                onPress={() => void act("respond", option.decision)}
              />
              {"warning" in option && option.warning ? (
                <Text className="text-sm text-danger">{option.warning}</Text>
              ) : null}
            </View>
          ))}
        </View>
      ) : null}
      {content?.kind === "user-input" ? (
        <RequestActionButton
          label={busy ? gt`Sending answer…` : gt`Send answer`}
          disabled={
            busy ||
            !mayRespond ||
            unreachable ||
            content.revision === undefined ||
            unavailable ||
            !complete
          }
          onPress={() => void act("respond")}
        />
      ) : null}
      {content?.kind === "user-input" && props.request.responseType === "message" ? (
        <RequestActionButton
          label={gt`Dismiss question`}
          tone="secondary"
          disabled={
            busy || !mayRespond || unreachable || content.revision === undefined || unavailable
          }
          onPress={() => void act("dismiss")}
        />
      ) : null}
      {error ? (
        <Text accessibilityRole="alert" className="text-sm text-danger">
          {error}
        </Text>
      ) : null}
      <RequestActionButton
        label={gt`Refresh request`}
        tone="secondary"
        disabled={busy}
        onPress={() => {
          setKey(randomUUID());
          refresh();
          props.onRefresh?.();
        }}
      />
      <RequestActionButton
        label={gt`Request details`}
        tone="secondary"
        accessibilityState={{ expanded: showDetails }}
        onPress={() => setShowDetails((value) => !value)}
      />
      {showDetails ? (
        <Text selectable className="text-xs text-foreground-muted">
          {gt`Environment: ${{ environmentId: props.request.environmentId }}
Thread: ${{ threadId: props.request.threadId }}
Request: ${{ requestId: props.request.requestId }}
Revision: ${{ revision: String(content?.revision ?? props.request.revision) }}`}
        </Text>
      ) : null}
    </View>
  );
}
