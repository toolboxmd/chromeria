import { useAtom, useAtomRefresh, useAtomValue } from "@effect/atom-react";
import {
  EMPTY_REMOTE_TASK_REACHABILITY_ATOM,
  remoteTaskReachabilityKey,
  resolveRemoteTaskUnreachable,
} from "@t3tools/client-runtime/state/remote-tasks";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { T, useGT, Var } from "gt-react";
import { useEffect, useRef, useState } from "react";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Subagent } from "@t3tools/contracts/orchestrationV2";
import type { PeerTaskSnapshot } from "@t3tools/contracts/peerTask";
import type {
  ProviderApprovalDecision,
  ProviderUserInputAnswers,
} from "@t3tools/contracts/providerPolicy";
import { remoteTasks } from "../../state/remoteTasks";
import { useAtomCommand } from "../../state/use-atom-command";
import { randomUUID } from "../../lib/utils";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Textarea } from "../ui/textarea";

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
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Share settled live read reachability with the viewer header and composer banner.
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
        gt`The response was not confirmed. Refresh the request before changing your answer; retrying unchanged keeps the same action identity.`,
      );
  };
  return (
    <section
      aria-label={gt`Remote pending request`}
      className="space-y-4 rounded-xl border border-border bg-card p-4"
    >
      <p className="text-sm font-medium text-muted-foreground">
        {isApproval
          ? gt`Approval requested`
          : gt({ context: "heading for a question an agent asks" })`Question`}
        {props.destinationLabel ? ` · ${props.destinationLabel}` : ""}
      </p>
      {unreachable ? (
        <p role="alert">
          <T>
            Remote environment is unreachable. Refresh when the link recovers to answer this
            request.
          </T>
        </p>
      ) : null}
      {unavailable ? (
        <p role="alert">
          {content?.unavailableReason ??
            gt`This request can no longer be answered. Start or continue the task to ask again.`}
        </p>
      ) : null}
      {!unreachable && AsyncResult.isFailure(result) ? (
        <p role="alert">
          <T>This request changed or is unavailable. Refresh to check its current state.</T>
        </p>
      ) : null}
      {content?.kind === "user-input"
        ? content.questions.map((question) => {
            const answer = answers[question.id] ?? question.initialAnswer;
            return (
              <div key={question.id} className="space-y-3">
                <label
                  htmlFor={`${props.request.requestId}:${question.id}`}
                  className="block font-medium"
                >
                  {question.question}
                </label>
                {question.options.length > 0 ? (
                  <p className="text-xs text-muted-foreground">
                    {question.multiSelect ? gt`Choose any that apply` : gt`Choose one`}
                    {question.required === false
                      ? ` · ${gt({ context: "question does not need an answer" })`Optional`}`
                      : ""}
                  </p>
                ) : null}
                <div className="flex flex-wrap gap-2">
                  {question.options.map((option) => {
                    const value = option.value ?? option.label;
                    const selected = Array.isArray(answer)
                      ? answer.includes(value)
                      : answer === value;
                    return (
                      <div key={option.label} className="space-y-1">
                        <Button
                          size="sm-multiline"
                          variant={selected ? "default" : "outline"}
                          aria-pressed={selected}
                          disabled={busy || !mayRespond || unreachable}
                          onClick={() =>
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
                        >
                          {option.label}
                        </Button>
                        {option.description ? (
                          <p className="text-xs text-muted-foreground">{option.description}</p>
                        ) : null}
                      </div>
                    );
                  })}
                </div>
                {question.allowCustomAnswer === false ? null : question.initialAnswer !==
                  undefined ? (
                  // An editor prefill is literal multiline text, as in the local composer.
                  <Textarea
                    id={`${props.request.requestId}:${question.id}`}
                    placeholder={gt`Your answer`}
                    value={String(answer ?? "")}
                    onChange={(event) =>
                      setAnswers((current) => ({ ...current, [question.id]: event.target.value }))
                    }
                    disabled={busy || !mayRespond || unreachable}
                  />
                ) : (
                  <Input
                    id={`${props.request.requestId}:${question.id}`}
                    placeholder={gt`Your answer`}
                    value={String(answer ?? "")}
                    onChange={(event) =>
                      setAnswers((current) => ({ ...current, [question.id]: event.target.value }))
                    }
                    disabled={busy || !mayRespond || unreachable}
                  />
                )}
              </div>
            );
          })
        : null}
      {content?.kind === "approval" ? (
        <div className="space-y-3">
          <p className="font-medium">
            {content.appName ? `${content.appName}: ` : ""}
            {content.prompt ?? content.requestKind}
          </p>
          <div className="flex flex-wrap gap-2">
            {(
              content.options ?? [
                { decision: "accept" as const, label: gt`Approve` },
                { decision: "decline" as const, label: gt`Deny` },
              ]
            ).map((option) => (
              <div key={option.decision}>
                <Button
                  variant="outline"
                  disabled={
                    busy ||
                    !mayRespond ||
                    unreachable ||
                    content.revision === undefined ||
                    unavailable
                  }
                  onClick={() => void act("respond", option.decision)}
                >
                  {option.label}
                </Button>
                {"warning" in option && option.warning ? <p role="note">{option.warning}</p> : null}
              </div>
            ))}
          </div>
        </div>
      ) : null}
      <div className="flex flex-wrap gap-2">
        {content?.kind === "user-input" ? (
          <Button
            disabled={
              busy ||
              !mayRespond ||
              unreachable ||
              content.revision === undefined ||
              unavailable ||
              !complete
            }
            onClick={() => void act("respond")}
          >
            {busy ? gt`Sending answer…` : gt`Send answer`}
          </Button>
        ) : null}
        {content?.kind === "user-input" && props.request.responseType === "message" ? (
          <Button
            variant="outline"
            disabled={
              busy || !mayRespond || unreachable || content.revision === undefined || unavailable
            }
            onClick={() => void act("dismiss")}
          >
            <T>Dismiss question</T>
          </Button>
        ) : null}
        <Button
          variant="outline"
          disabled={busy}
          onClick={() => {
            setKey(randomUUID());
            refresh();
            props.onRefresh?.();
          }}
        >
          <T>Refresh request</T>
        </Button>
      </div>
      {error ? <p role="alert">{error}</p> : null}
      <Button
        variant="ghost"
        size="sm"
        aria-expanded={showDetails}
        onClick={() => setShowDetails((value) => !value)}
      >
        <T>Request details</T>
      </Button>
      {showDetails ? (
        <p className="break-all text-xs text-muted-foreground">
          <T>
            Environment: <Var>{props.request.environmentId}</Var>
            <br />
            Thread: <Var>{props.request.threadId}</Var>
            <br />
            Request: <Var>{props.request.requestId}</Var>
            <br />
            Revision: <Var>{content?.revision ?? props.request.revision}</Var>
          </T>
        </p>
      ) : null}
    </section>
  );
}
