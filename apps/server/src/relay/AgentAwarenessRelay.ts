import { makeForegroundWorkTracker } from "../orchestration-v2/foregroundWork.ts";
import {
  type AgentAwarenessThread,
  rollsUpToParentAwareness,
  type LocalPendingWaitAwareness,
} from "../orchestration-v2/ProjectionStore.ts";
import { ThreadId, type EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  isListedThreadLineage,
  type OrchestrationV2DomainEvent,
  isProviderNativeSubagentThread,
} from "@t3tools/contracts/orchestrationV2";
import type { ClientActivityLease } from "@t3tools/contracts/background";
import { isStrictIsoDateTime } from "@t3tools/contracts/peerTask";
import type { Project } from "@t3tools/contracts/project";
import {
  RelayApi,
  RelayAgentActivityPublishRateLimitedError,
  RelayAuthInvalidError,
  type RelayAgentActivityPublishProofPayload,
  type RelayAgentActivityState,
} from "@t3tools/contracts/relay";
import {
  type SubagentRequestAwareness,
  captainMayAnswer,
  projectThreadAwarenessV2,
  requestAlertsParent,
  subagentQuestion,
  subagentUserWait,
  turnItemCanChangeUserWait,
  isExpiredAgentActivityState,
} from "@t3tools/shared/agentAwareness";
import {
  backgroundWorkHoldsCompletion,
  monitorHoldsWakeCompletion,
  turnItemUpdateCanEndBackgroundWork,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { makeDrainableWorker } from "@t3tools/shared/DrainableWorker";
import { withRelayClientTracing } from "@t3tools/shared/relayTracing";
import { normalizeRelayIssuer, RELAY_ACTIVITY_PUBLISH_TYP } from "@t3tools/shared/relayJwt";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Latch from "effect/Latch";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import {
  AGENT_ACTIVITY_PENDING_REMOVALS_SECRET,
  isAgentActivityPublishingEnabledValue,
  PUBLISH_AGENT_ACTIVITY_SECRET,
  RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
  RELAY_ISSUER_SECRET,
  RELAY_URL_SECRET,
} from "../cloud/config.ts";
import { EnvironmentSigningKey } from "../cloud/environmentKeys.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { isSnoozed } from "../orchestration-v2/ThreadSettlementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";

export class AgentAwarenessRelay extends Context.Service<
  AgentAwarenessRelay,
  {
    readonly publishThread: (threadId: ThreadId) => Effect.Effect<void>;
    readonly drain: Effect.Effect<void>;
    readonly requestCatchUp: () => Effect.Effect<void>;
    /** Call once the link's credential is gone, before another link is stored. */
    readonly forgetLink: Effect.Effect<void>;
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/relay/AgentAwarenessRelay") {}

function eventThreadId(event: OrchestrationV2DomainEvent): ThreadId {
  return event.threadId;
}

function shouldPublishAgentAwarenessEvent(
  event: OrchestrationV2DomainEvent,
  foreground: boolean,
): boolean {
  if (event.type === "thread.created" && event.payload.historyOrigin === "v1_import") {
    return false;
  }
  switch (event.type) {
    case "thread.created":
    case "thread.archived":
    case "thread.unarchived":
    case "thread.deleted":
    case "thread.metadata-updated":
    case "thread.pull-request-link-updated":
    case "thread.pull-request-synced":
    case "thread.issue-synced":
    case "thread.settled":
    case "thread.model-selection-updated":
    case "thread.provider-switched":
    case "run.created":
    case "run.updated":
    case "runtime-request.updated":
    case "subagent.updated":
    case "provider-thread.updated":
      return true;
    // Unsettling must not re-alert a dismissed result.
    case "thread.unsettled":
    case "thread.guest-share-updated":
    case "thread.snoozed":
    case "thread.unsnoozed":
    case "thread.auto-settle-set":
    case "thread.pinned":
    case "thread.unpinned":
    case "thread.pin-reordered":
    case "thread.active-reordered":
    case "thread.tags-updated":
    case "thread.tool-overrides-updated":
    case "thread.visited":
    case "thread.visit-recorded":
    case "thread.marked-unread":
    case "thread.runtime-mode-updated":
    case "thread.interaction-mode-updated":
    case "run.background-work-cancelled":
    case "run.output-submitted":
    case "run-attempt.created":
    case "run-attempt.updated":
    case "node.updated":
    case "provider-session.attached":
    case "provider-session.updated":
    case "provider-session.detached":
    case "provider-turn.updated":
      return false;
    case "turn-item.updated":
      return (
        turnItemCanChangeUserWait(event.payload) ||
        (!foreground && turnItemUpdateCanEndBackgroundWork(event.payload))
      );
    case "message.updated":
    case "plan.updated":
    case "checkpoint-scope.created":
    case "checkpoint.captured":
    case "checkpoint.rollback-requested":
    case "context-handoff.updated":
    case "context-transfer.created":
    case "context-transfer.updated":
      return false;
  }
}

export const makeAgentAwarenessPublishWorker = Effect.fnUntraced(function* <R>(
  publish: (threadId: ThreadId) => Effect.Effect<void, never, R>,
) {
  const queued = new Set<ThreadId>();
  const worker = yield* makeDrainableWorker((threadId: ThreadId) =>
    Effect.sync(() => queued.delete(threadId)).pipe(Effect.andThen(publish(threadId))),
  );
  const enqueue = (threadId: ThreadId) =>
    Effect.suspend(() => {
      if (queued.has(threadId)) return Effect.void;
      // Remove queued IDs when processing starts so publication can queue one later update.
      queued.add(threadId);
      return worker.enqueue(threadId);
    }).pipe(Effect.uninterruptible);
  return { enqueue, drain: worker.drain };
});

function agentAwarenessPublishIdentity(
  state: RelayAgentActivityState | null,
  waitRequestId: string | null = null,
  latestRunId: AgentAwarenessThread["latestRunId"] = null,
): string {
  if (state === null) {
    return "null";
  }
  const { updatedAt: _updatedAt, modelTitle, ...rest } = state;
  // The relay alerts on every result or wait it receives, and picking another model is not a new one.
  const meaningfulState = isHeartbeatPhase(state.phase) ? { ...rest, modelTitle } : rest;
  // A publish pause can hide the running phase between two results, just as
  // a next request reads the same as the last one but is a new wait.
  const id = state.phase === "completed" || state.phase === "failed" ? latestRunId : waitRequestId;
  return JSON.stringify(id === null ? meaningfulState : [meaningfulState, id]);
}

function remoteAwarenessPublishIdentity(
  state: RelayAgentActivityState,
  remoteWait: SubagentRequestAwareness,
): string {
  const { updatedAt: _updatedAt, ...meaningfulState } = state;
  // Disjoint from main's local publish identities ("null", "{...}", "[...]") so switching between
  // remote waits or between an expired remote wait and a local wait always publishes once.
  return `remote:${JSON.stringify([meaningfulState, remoteWait.requestId])}`;
}

function isRemotePublishIdentity(identity: string | undefined): boolean {
  return identity !== undefined && identity.startsWith("remote:");
}

const CLEARED_PUBLISH_IDENTITY = agentAwarenessPublishIdentity(null);
const UNCONFIRMED_PUBLISH_IDENTITY = "unconfirmed";
// The sweep finds the waits of remote children by this prefix.
const UNCONFIRMED_REMOTE_PUBLISH_IDENTITY = `remote:${UNCONFIRMED_PUBLISH_IDENTITY}`;

// A published tombstone stays recorded so repeats are skipped, but it is not live state.
function hasLivePublishedState(
  publishedStateByThread: ReadonlyMap<ThreadId, string>,
  threadId: ThreadId,
): boolean {
  const identity = publishedStateByThread.get(threadId);
  return identity !== undefined && identity !== CLEARED_PUBLISH_IDENTITY;
}

function resolveAgentActivityPublishingStartupState(input: {
  readonly relayConfigured: boolean;
  readonly publishEnabled: boolean;
}): "waiting-for-link" | "disabled" | "enabled" {
  if (!input.relayConfigured) {
    return "waiting-for-link";
  }
  return input.publishEnabled ? "enabled" : "disabled";
}

// The relay marks a Live Activity stale 10 minutes after each push, so a long run with no phase
// change must be re-published sooner or iOS shows "Out of date".
const RELAY_AGENT_ACTIVITY_HEARTBEAT_INTERVAL_MS = 4 * 60 * 1000;

// Waiting phases are left out: Android keys alerts by phase and time, so a fresh time would re-alert.
function isHeartbeatPhase(phase: RelayAgentActivityState["phase"] | undefined): boolean {
  return phase === "starting" || phase === "running";
}

function isWaitingPhase(phase: RelayAgentActivityState["phase"] | undefined): boolean {
  return phase === "waiting_for_approval" || phase === "waiting_for_input";
}

// The same wait reads the same apart from the project and thread titles, which a rename changes.
function waitIdentity(state: RelayAgentActivityState, waitRequestId: string | null): string {
  return agentAwarenessPublishIdentity(
    { ...state, projectTitle: "", threadTitle: "" },
    waitRequestId,
  );
}

/** How long a finished turn waits to be read before phones alert, while someone is at a computer. */
export const PHONE_ALERT_HOLD_MS = 2 * 60 * 1000;
// A result left unsent by a restart still alerts when it is at most this old.
const RESTARTED_ALERT_MAX_AGE_MS = 5 * 60 * 1000;

/** A finished turn whose alert has not gone out. */
interface HeldCompletion {
  readonly runId: AgentAwarenessThread["latestRunId"];
  readonly projectId: string | null;
  readonly state: RelayAgentActivityState;
  /** A visit from this time on has seen the result. */
  readonly resultAtMs: number;
  /** Left unsent by the process before this one, so it has waited already. */
  readonly restarted: boolean;
  /** When an earlier unread result of this thread was due, so back-to-back turns still alert. */
  readonly dueMs: number | null;
  /** Set while the alert waits to be read. */
  holdUntilMs?: number;
  /** The relay drops alerts stamped over two minutes ago, so a late one is stamped when it goes out. */
  releasedAt?: string;
}

const RELAY_AGENT_ACTIVITY_DETAIL_MAX_LENGTH = 160;
const REDACTED_RELAY_AGENT_FAILURE_DETAIL = "The agent run failed.";
const RELAY_AGENT_ACTIVITY_RETRY_DELAYS_MS = [1_000, 2_000, 4_000, 8_000, 16_000] as const;
const isRelayAuthInvalidError = Schema.is(RelayAuthInvalidError);
const isRelayPublishRateLimitedError = Schema.is(RelayAgentActivityPublishRateLimitedError);
const PendingRemovalsJson = Schema.fromJsonString(Schema.Array(ThreadId));
const decodePendingRemovals = Schema.decodeUnknownOption(PendingRemovalsJson);
const encodePendingRemovals = Schema.encodeEffect(PendingRemovalsJson);
// Nothing else re-queues a thread when the network returns, so a lost terminal state is retried until it lands.
const RELAY_AGENT_ACTIVITY_STEADY_RETRY_DELAY_MS = 60_000;

function sanitizeRelayAgentActivityState(
  state: RelayAgentActivityState | null,
): RelayAgentActivityState | null {
  if (state === null) {
    return null;
  }
  const { detail: _detail, ...rest } = state;
  const detail = (state.phase === "failed" ? REDACTED_RELAY_AGENT_FAILURE_DETAIL : state.detail)
    ?.trim()
    .slice(0, RELAY_AGENT_ACTIVITY_DETAIL_MAX_LENGTH)
    .trim();
  return detail ? { ...rest, detail } : rest;
}

function relayEnvironmentClient(token: string) {
  return HttpClient.mapRequest(HttpClientRequest.setHeader("authorization", `Bearer ${token}`));
}

function deliveryStats(
  deliveries: ReadonlyArray<{
    readonly ok: boolean;
    readonly queued?: boolean | undefined;
    readonly kind: string;
    readonly apnsStatus?: number | null;
    readonly apnsReason?: string | null;
  }>,
) {
  let queued = 0;
  let successful = 0;
  let failed = 0;
  const failedReasons: string[] = [];
  const kinds = new Set<string>();

  for (const delivery of deliveries) {
    kinds.add(delivery.kind);
    if (delivery.queued) {
      queued += 1;
      continue;
    }
    if (delivery.ok) {
      successful += 1;
      continue;
    }
    failed += 1;
    failedReasons.push(`${delivery.apnsStatus ?? "transport"}:${delivery.apnsReason ?? "unknown"}`);
  }

  return {
    total: deliveries.length,
    queued,
    successful,
    failed,
    kinds: [...kinds],
    failedReasons,
  };
}

const makePublishProof = Effect.fn("makePublishProof")(function* (input: {
  readonly relayIssuer: string;
  readonly environmentId: string;
  readonly threadId: ThreadId;
  readonly state: RelayAgentActivityState | null;
  readonly jti: string;
  readonly now?: DateTime.Utc;
}) {
  const now = input.now ?? (yield* DateTime.now);
  const expiresAt = DateTime.add(now, { minutes: 5 });
  const payload = {
    iss: `t3-env:${input.environmentId}`,
    aud: normalizeRelayIssuer(input.relayIssuer),
    sub: input.environmentId,
    jti: input.jti,
    iat: Math.floor(now.epochMilliseconds / 1_000),
    exp: Math.floor(expiresAt.epochMilliseconds / 1_000),
    environmentId: input.environmentId as RelayAgentActivityPublishProofPayload["environmentId"],
    threadId: input.threadId,
    state: input.state,
  } satisfies RelayAgentActivityPublishProofPayload;
  const signingKey = yield* EnvironmentSigningKey;
  return yield* signingKey.sign({ typ: RELAY_ACTIVITY_PUBLISH_TYP, payload });
});

function describeThreadShellForAwareness(
  thread: Option.Option<AgentAwarenessThread>,
): Record<string, unknown> {
  if (Option.isNone(thread)) {
    return { found: false };
  }
  const shell = thread.value;
  return {
    found: true,
    status: shell.status,
    activityRunStatus: shell.activityRunStatus ?? null,
    activeRunId: shell.activeRunId ?? null,
    latestRunId: shell.latestRunId ?? null,
    pendingRuntimeRequestKind: shell.pendingRuntimeRequest?.kind ?? null,
    remotePendingRequest: shell.remotePendingRequest ?? null,
    hasActionableProposedPlan: shell.hasActionableProposedPlan,
  };
}

interface WaitingChild {
  readonly topLevelThreadId: ThreadId;
  alert?: { readonly requestId: string; readonly updatedAt: string };
}

interface SubagentWait extends SubagentRequestAwareness {
  readonly child: WaitingChild;
}

const hasSideChatResult = (environmentId: EnvironmentId, thread: AgentAwarenessThread) =>
  thread.lineage.sideChat === true &&
  thread.archivedAt === null &&
  projectThreadAwarenessV2({ environmentId, project: { title: "" }, thread }) !== null;

function localRuntimeWaitsOf(
  thread: AgentAwarenessThread,
): ReadonlyArray<LocalPendingWaitAwareness> {
  if (thread.localPendingWaits !== undefined) {
    return thread.localPendingWaits;
  }
  if (thread.pendingRuntimeRequest === null) {
    return [];
  }
  return [
    {
      kind: thread.pendingRuntimeRequest.kind,
      ...(thread.pendingRuntimeRequest.userOnly === true ? { userOnly: true } : {}),
      durableCreatedAt: DateTime.formatIso(thread.pendingRuntimeRequest.createdAt),
    },
  ];
}

function durableLocalTimeIsLive(
  rawTimestamp: string | null | undefined,
  waitsForInput: boolean,
  nowMs: number,
): boolean {
  if (!isStrictIsoDateTime(rawTimestamp)) return true;
  const parsed = DateTime.make(rawTimestamp);
  if (Option.isNone(parsed)) return true;
  return !isExpiredWait({ updatedAt: parsed.value, waitsForInput }, nowMs);
}

function hasAnyLocalChildWait(thread: AgentAwarenessThread | null): boolean {
  if (thread === null || thread.archivedAt !== null) return false;
  if (thread.archivedAt === null && subagentUserWait(thread) !== null) return true;
  if (thread.activityRunStatus == null) return false;
  return localRuntimeWaitsOf(thread).some((wait) => requestAlertsParent(thread, wait));
}

// Local state is live if ANY local wait on the parent (every pending runtime request, secret/link
// card, and needsUserAction background task) is live by its own strict ISO durable creation time
// (or undated / failing strict ISO validation). Never fall back to thread.updatedAt or item.updatedAt.
function hasLiveParentLocalWait(thread: AgentAwarenessThread, nowMs: number): boolean {
  for (const wait of localRuntimeWaitsOf(thread)) {
    if (wait.kind === "auth_refresh") continue;
    if (durableLocalTimeIsLive(wait.durableCreatedAt, wait.kind === "user_input", nowMs)) {
      return true;
    }
  }
  for (const task of thread.pendingBackgroundTasks ?? []) {
    if (task.needsUserAction !== true) continue;
    if (durableLocalTimeIsLive(task.needsUserActionAt, true, nowMs)) {
      return true;
    }
  }
  return false;
}

function durableLocalChildWaitIsLive(thread: AgentAwarenessThread, nowMs: number): boolean {
  const subagent =
    thread.lineage.relationshipToParent === "subagent" && !isProviderNativeSubagentThread(thread);
  if (!subagent && thread.lineage.sideChat !== true) return false;
  if (thread.activityRunStatus != null) {
    for (const wait of localRuntimeWaitsOf(thread)) {
      if (!requestAlertsParent(thread, wait)) continue;
      if (durableLocalTimeIsLive(wait.durableCreatedAt, wait.kind === "user_input", nowMs)) {
        return true;
      }
    }
  }
  for (const candidate of thread.pendingBackgroundTasks ?? []) {
    if (candidate.needsUserAction !== true) continue;
    if (durableLocalTimeIsLive(candidate.needsUserActionAt, true, nowMs)) {
      return true;
    }
  }
  return false;
}

function isExpiredWait(
  wait: Pick<SubagentRequestAwareness, "updatedAt" | "waitsForInput">,
  nowMs: number,
): boolean {
  return isExpiredAgentActivityState(
    {
      phase: wait.waitsForInput === true ? "waiting_for_input" : "waiting_for_approval",
      updatedAt: DateTime.formatIso(wait.updatedAt),
    },
    nowMs,
  );
}

function liveRemotePendingRequests(
  thread: AgentAwarenessThread | null,
  nowMs: number,
): ReadonlyArray<SubagentRequestAwareness> {
  if (thread === null || thread.archivedAt !== null) return [];
  return (thread.remotePendingRequests ?? []).filter((request) => !isExpiredWait(request, nowMs));
}

function remoteChildWaits(
  thread: AgentAwarenessThread | null,
  nowMs: number,
): ReadonlyArray<SubagentRequestAwareness> {
  if (thread === null || thread.archivedAt !== null) return [];
  const isChild =
    (thread.lineage.relationshipToParent === "subagent" &&
      !isProviderNativeSubagentThread(thread)) ||
    thread.lineage.sideChat === true;
  if (!isChild) return [];
  return liveRemotePendingRequests(thread, nowMs);
}

function selectPrimaryLiveRemoteWait(
  waits: ReadonlyArray<SubagentRequestAwareness>,
): SubagentRequestAwareness | null {
  let primary: SubagentRequestAwareness | null = null;
  for (const wait of waits) {
    if (
      primary === null ||
      Number(wait.waitsForInput === true) < Number(primary.waitsForInput === true) ||
      (Number(wait.waitsForInput === true) === Number(primary.waitsForInput === true) &&
        (DateTime.isLessThan(wait.updatedAt, primary.updatedAt) ||
          (DateTime.Equivalence(wait.updatedAt, primary.updatedAt) &&
            wait.requestId.localeCompare(primary.requestId) < 0)))
    ) {
      primary = wait;
    }
  }
  return primary;
}

function resolveAgentAwarenessRelayPublishSnapshot(input: {
  readonly environmentId: EnvironmentId;
  readonly thread: Option.Option<AgentAwarenessThread>;
  readonly project: Option.Option<Project>;
  readonly pendingSubagentRequest: SubagentWait | null;
}): {
  readonly projectId: string | null;
  readonly state: RelayAgentActivityState | null;
  /** The child request behind the state's wait, when the parent isn't waiting itself. */
  readonly subagentWait: SubagentWait | null;
  /** The request the state waits on, the thread's own or its child's. */
  readonly waitRequestId: string | null;
  readonly reason: "snapshot" | "thread-not-found" | "project-not-found";
} {
  if (Option.isNone(input.thread)) {
    return {
      projectId: null,
      state: null,
      subagentWait: null,
      waitRequestId: null,
      reason: "thread-not-found",
    };
  }
  if (Option.isNone(input.project)) {
    return {
      projectId: input.thread.value.projectId,
      state: null,
      subagentWait: null,
      waitRequestId: null,
      reason: "project-not-found",
    };
  }
  // Relay alerting layers timestamped remote waits separately on top of main's local projection;
  // ignore shell-only remotePendingRequest so undated pre-upgrade rows stay in the thread shell
  // without alerting under thread.updatedAt.
  const awarenessInput = {
    environmentId: input.environmentId,
    project: input.project.value,
    thread: { ...input.thread.value, remotePendingRequest: null },
  };
  const state = projectThreadAwarenessV2({
    ...awarenessInput,
    pendingSubagentRequest: input.pendingSubagentRequest,
  });
  const childDrivesWait =
    input.pendingSubagentRequest !== null &&
    state?.phase !== projectThreadAwarenessV2(awarenessInput)?.phase;
  const ownRequest = input.thread.value.pendingRuntimeRequest;
  const subagentWait = childDrivesWait ? input.pendingSubagentRequest : null;
  return {
    projectId: input.thread.value.projectId,
    state: snoozedCompletion(input.thread.value, state)
      ? null
      : sanitizeRelayAgentActivityState(state),
    subagentWait,
    waitRequestId:
      subagentWait?.requestId ??
      (ownRequest !== null && ownRequest.kind !== "auth_refresh" ? ownRequest.id : null),
    reason: "snapshot",
  };
}

// Checked at completion time, so a completion processed after the wake stays silent too.
function snoozedCompletion(
  thread: AgentAwarenessThread,
  state: { readonly phase: string } | null,
): boolean {
  if (state?.phase !== "completed" || thread.latestRunCompletedAt == null) return false;
  const completedAt = DateTime.toEpochMillis(thread.latestRunCompletedAt);
  if (thread.snoozedAt != null && completedAt < DateTime.toEpochMillis(thread.snoozedAt)) {
    return false;
  }
  return isSnoozed(thread, completedAt);
}

function terminalWorkSinceStart(thread: AgentAwarenessThread, startedAt: number): boolean {
  return (
    thread.latestRunCompletedAt != null &&
    DateTime.toEpochMillis(thread.latestRunCompletedAt) > startedAt
  );
}

/** The run has ended, but its result is still to come from background work. */
function backgroundOwesResult(thread: AgentAwarenessThread): boolean {
  return (
    (thread.activityRunStatus ?? thread.status) === "completed" &&
    (backgroundWorkHoldsCompletion(thread.pendingBackgroundTasks ?? []) ||
      monitorHoldsWakeCompletion(thread))
  );
}

function resultReadSince(thread: AgentAwarenessThread, resultAtMs: number): boolean {
  return thread.lastVisitedAt != null && DateTime.toEpochMillis(thread.lastVisitedAt) >= resultAtMs;
}

export function resolveAgentAwarenessRelayActiveThreadIds(input: {
  readonly environmentId: EnvironmentId;
  readonly startedAt: number;
  readonly nowMs?: number;
  readonly projects: ReadonlyArray<Pick<Project, "id" | "title">>;
  readonly threads: ReadonlyArray<AgentAwarenessThread>;
}): ReadonlyArray<ThreadId> {
  const nowMs = input.nowMs ?? input.startedAt;
  const projectById = new Map(input.projects.map((project) => [project.id, project]));
  return input.threads
    .filter((thread) => {
      // Publishing a waiting subagent republishes its top-level thread. So does a question, which a
      // captain may have left to the user.
      if (subagentUserWait(thread) !== null || subagentQuestion(thread) !== null) return true;
      if (!isListedThreadLineage(thread.lineage) && remoteChildWaits(thread, nowMs).length > 0) {
        return true;
      }
      const project = projectById.get(thread.projectId);
      if (!project) {
        return false;
      }
      if (
        isListedThreadLineage(thread.lineage) &&
        liveRemotePendingRequests(thread, nowMs).length > 0
      ) {
        return true;
      }
      const state = projectThreadAwarenessV2({
        environmentId: input.environmentId,
        project,
        thread: { ...thread, remotePendingRequest: null },
      });
      return (
        state !== null &&
        (state.phase !== "completed" && state.phase !== "failed"
          ? true
          : terminalWorkSinceStart(thread, input.startedAt))
      );
    })
    .map((thread) => thread.id);
}

export interface AgentAwarenessSource {
  readonly threads: Pick<
    ThreadManagement.ThreadManagementService["Service"],
    "getAgentAwarenessSnapshot" | "streamReactorEvents"
  >;
  readonly projects: Pick<ProjectService.ProjectService["Service"], "getById" | "snapshot">;
  readonly clientLeases: Effect.Effect<ReadonlyArray<ClientActivityLease>>;
  readonly holdPhoneAlerts: Effect.Effect<boolean>;
}

/** @public */
export const makeWithSource = Effect.fn("AgentAwarenessRelay.makeWithSource")(function* ({
  threads,
  projects,
  clientLeases,
  holdPhoneAlerts,
}: AgentAwarenessSource) {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const serverEnvironment = yield* ServerEnvironment.ServerEnvironmentIdentity;
  const random = yield* SecureRandom.SecureRandom;
  const signingKey = yield* EnvironmentSigningKey;
  const scope = yield* Effect.scope;
  const startedAt = (yield* DateTime.now).epochMilliseconds;
  const catchUpRequests = yield* Queue.dropping<void>(1);
  const catchUpIdle = yield* Latch.make(true);
  const publishedStateByThreadRef = yield* Ref.make(new Map<ThreadId, string>());
  // Threads last published as starting or running, the only ones the heartbeat renews. True once
  // the sweep owes one a re-publish, and until that publish succeeds, so a failed one is retried.
  const heartbeatDueByWorkingThread = new Map<ThreadId, boolean>();
  // A project rename emits no thread event, so the sweep re-reads waiting threads. The thread's time
  // can move without a new wait, so each open wait keeps the time it was first sent with, even if
  // the answer was lost, and Android does not re-alert.
  const publishedWaitsByThread = new Map<ThreadId, Map<string, string>>();
  // Android keys alerts by phase and time. Keep each child's first alert time through parent
  // renames, relinks, the parent's own requests, and a sibling's newer request taking over the row.
  const subagentRequests = new Map<ThreadId, WaitingChild>();
  // Separate remote-wait layer discovery caches; never alters main's local shadow maps.
  const remoteChildParents = new Map<ThreadId, ThreadId>();
  const durableLocalChildParents = new Map<ThreadId, ThreadId>();
  let allRemoteChildrenSeeded = false;
  const seededRemoteRootThreadIds = new Set<ThreadId>();
  // Removals and terminal updates the relay has not confirmed. Persisted because a restart loses
  // the hold and retry timers, and nothing else re-sends them; the relay would show a live row
  // as running until its TTL.
  const pendingRemovals = new Set<ThreadId>(
    yield* secrets.get(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET).pipe(
      Effect.map((bytes) =>
        Option.isSome(bytes)
          ? Option.getOrElse(decodePendingRemovals(new TextDecoder().decode(bytes.value)), () => [])
          : [],
      ),
      Effect.orElseSucceed((): ReadonlyArray<ThreadId> => []),
    ),
  );
  const savePendingRemovals = Effect.suspend(() =>
    encodePendingRemovals([...pendingRemovals]),
  ).pipe(
    Effect.flatMap((json) =>
      secrets.set(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET, new TextEncoder().encode(json)),
    ),
    Effect.catch((error) =>
      Effect.logWarning("failed to save pending agent activity removals", { error }),
    ),
  );
  const setPendingRemoval = (threadId: ThreadId, pending: boolean) =>
    Effect.suspend(() => {
      if (pendingRemovals.has(threadId) === pending) return Effect.void;
      if (pending) pendingRemovals.add(threadId);
      else pendingRemovals.delete(threadId);
      return savePendingRemovals;
    });

  const readSecretString = (name: string) =>
    secrets
      .get(name)
      .pipe(
        Effect.map((bytes) =>
          Option.isSome(bytes) ? new TextDecoder().decode(bytes.value) : null,
        ),
      );

  const readRelayConfig = Effect.gen(function* () {
    const [url, issuer, environmentCredential] = yield* Effect.all(
      [
        readSecretString(RELAY_URL_SECRET),
        readSecretString(RELAY_ISSUER_SECRET),
        readSecretString(RELAY_ENVIRONMENT_CREDENTIAL_SECRET),
      ],
      { concurrency: "unbounded" },
    );
    return url && environmentCredential
      ? { url, issuer: issuer ?? url, environmentCredential }
      : null;
  });

  const readPublishAgentActivityEnabled = readSecretString(PUBLISH_AGENT_ACTIVITY_SECRET).pipe(
    Effect.map(isAgentActivityPublishingEnabledValue),
  );

  const makeRelayClient = (relayConfig: {
    readonly url: string;
    readonly environmentCredential: string;
  }) =>
    HttpApiClient.make(RelayApi, {
      baseUrl: relayConfig.url,
      transformClient: relayEnvironmentClient(relayConfig.environmentCredential),
    });

  let cachedRelayClient: Effect.Success<ReturnType<typeof makeRelayClient>> | undefined;
  let publishedRelayConfig: NonNullable<Effect.Success<typeof readRelayConfig>> | undefined;

  // Confirm through the same worker so tombstones cannot race live updates; recovery clears the deadline.
  const publishConfirmDeadlines = new Map<ThreadId, number>();
  // Completions waiting to be confirmed or read, so a thread that settles meanwhile still alerts.
  const heldCompletions = new Map<ThreadId, HeldCompletion>();
  // Runs read before they alerted. Later updates to the thread must not alert for them. Kept across
  // links, like the read itself.
  const readRuns = new Map<ThreadId, AgentAwarenessThread["latestRunId"]>();
  // Runs seen ended with background work still going. Their result lands when that work ends.
  const backgroundRuns = new Map<ThreadId, AgentAwarenessThread["latestRunId"]>();
  let lastUserMessage: { readonly atMs: number; readonly fromPhone: boolean } | null = null;
  const atComputer = Effect.map(clientLeases, (leases) =>
    BackgroundPolicy.isComputerInUse(
      leases,
      lastUserMessage?.fromPhone === true ? lastUserMessage.atMs : null,
    ),
  );
  let schedulePublishConfirm: (threadId: ThreadId, delayMs?: number) => Effect.Effect<void> = () =>
    Effect.void;
  // Bumped when the link is forgotten, so nothing armed or in flight under it reaches the next.
  let linkGeneration = 0;
  const publishRetries = new Map<
    ThreadId,
    { readonly attempts: number; timer: Fiber.Fiber<void> | undefined }
  >();
  const cancelPublishRetry = Effect.fnUntraced(function* (threadId: ThreadId) {
    const retry = publishRetries.get(threadId);
    publishRetries.delete(threadId);
    if (retry?.timer !== undefined) yield* Fiber.interrupt(retry.timer);
  });
  const cancelPublishRetries = Effect.suspend(() =>
    Effect.forEach([...publishRetries.keys()], cancelPublishRetry, { discard: true }),
  );
  let schedulePublishRetry: (threadId: ThreadId) => Effect.Effect<void> = () => Effect.void;
  // A not_authorized rejection is permanent for this credential; relinking stores a new one.
  let rejectedEnvironmentCredential: string | undefined;
  let enqueueTopLevelPublish: (threadId: ThreadId) => Effect.Effect<void> = () => Effect.void;
  // The relay limits publishes per environment, so a 429 pauses every thread. Threads that change
  // during the pause publish their latest state once when it ends.
  let publishPausedUntilMs = 0;
  const pausedThreads = new Set<ThreadId>();
  const pausePublishing = Effect.fnUntraced(function* (
    threadId: ThreadId,
    retryAfterSeconds: number,
  ) {
    pausedThreads.add(threadId);
    yield* cancelPublishRetry(threadId);
    const now = yield* Clock.currentTimeMillis;
    if (now < publishPausedUntilMs) return;
    publishPausedUntilMs = now + retryAfterSeconds * 1_000;
    yield* Effect.logWarning("T3 Connect is rate limiting agent activity; pausing publishes", {
      retryAfterSeconds,
    });
    yield* Effect.sleep(retryAfterSeconds * 1_000).pipe(
      Effect.andThen(
        Effect.suspend(() => {
          const threads = [...pausedThreads];
          pausedThreads.clear();
          return Effect.forEach(threads, (id) => enqueueTopLevelPublish(id), { discard: true });
        }),
      ),
      Effect.forkIn(scope),
    );
  });
  const resetPublishedConnection = Effect.fnUntraced(function* (options?: {
    readonly clearSeedCache?: boolean;
  }) {
    publishedRelayConfig = undefined;
    cachedRelayClient = undefined;
    publishConfirmDeadlines.clear();
    heldCompletions.clear();
    heartbeatDueByWorkingThread.clear();
    publishedWaitsByThread.clear();
    if (options?.clearSeedCache === true) {
      allRemoteChildrenSeeded = false;
      seededRemoteRootThreadIds.clear();
    }
    yield* Ref.set(publishedStateByThreadRef, new Map());
  });

  // Everything published or owed belongs to the link, so the next link must not replay it. This
  // never waits on a publish: unlink has to answer within the CLI's deadline. The rate limit is
  // the environment's, so its deadline stays.
  const forgetLink = Effect.suspend(() => {
    linkGeneration += 1;
    pendingRemovals.clear();
    pausedThreads.clear();
    return Effect.all(
      [
        cancelPublishRetries,
        resetPublishedConnection({ clearSeedCache: true }),
        secrets
          .remove(AGENT_ACTIVITY_PENDING_REMOVALS_SECRET)
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning("failed to clear pending agent activity removals", { error }),
            ),
          ),
      ],
      { discard: true },
    );
  }).pipe(Effect.uninterruptible, Effect.withSpan("AgentAwarenessRelay.forgetLink"));

  const publishThreadUnsafe = Effect.fn("publishThreadUnsafe")(function* (threadId: ThreadId) {
    const publishAgentActivity = yield* readPublishAgentActivityEnabled;
    if (!publishAgentActivity) {
      yield* cancelPublishRetries;
      yield* resetPublishedConnection({ clearSeedCache: true });
      yield* Effect.logDebug("agent activity publish skipped; publication disabled", {
        threadId,
      });
      return;
    }
    const relayConfig = yield* readRelayConfig;
    if (!relayConfig) {
      yield* cancelPublishRetries;
      yield* resetPublishedConnection({ clearSeedCache: true });
      yield* Effect.logDebug("agent activity publish skipped; relay link credentials unavailable", {
        threadId,
      });
      return;
    }
    if (relayConfig.environmentCredential === rejectedEnvironmentCredential) {
      yield* cancelPublishRetries;
      yield* Effect.logDebug("agent activity publish skipped; relay rejected this link", {
        threadId,
      });
      return;
    }
    if (
      publishedRelayConfig?.url !== relayConfig.url ||
      publishedRelayConfig.issuer !== relayConfig.issuer ||
      publishedRelayConfig.environmentCredential !== relayConfig.environmentCredential
    ) {
      yield* resetPublishedConnection();
      publishedRelayConfig = relayConfig;
    }
    const environmentId = yield* serverEnvironment.getEnvironmentId;

    const publishState = Effect.fn("relay.agent_activity.publish")(function* (input: {
      readonly projectId: string | null;
      readonly state: RelayAgentActivityState | null;
      readonly reason: string;
      readonly now?: DateTime.Utc;
      readonly proof?: string;
      readonly heartbeatDue?: boolean;
      readonly remote?: boolean;
    }) {
      if (cachedRelayClient === undefined) {
        cachedRelayClient = yield* makeRelayClient(relayConfig);
      }
      const relayClient = cachedRelayClient;
      const proof =
        input.proof ??
        (yield* makePublishProof({
          relayIssuer: relayConfig.issuer,
          environmentId,
          threadId,
          state: input.state,
          jti: yield* random.uuidV4(),
          ...(input.now !== undefined ? { now: input.now } : {}),
        }).pipe(Effect.provideService(EnvironmentSigningKey, signingKey)));

      yield* Effect.logInfo("publishing agent activity for thread", {
        environmentId,
        threadId,
        projectId: input.projectId,
        statePhase: input.state?.phase ?? null,
        hasState: input.state !== null,
        reason: input.reason,
      });

      const response = yield* relayClient.server
        .publishAgentActivity({
          params: {
            environmentId,
            threadId,
          },
          payload: {
            state: input.state,
            proof,
          },
        })
        .pipe(
          Effect.timeout("10 seconds"),
          Effect.tapErrorTag("TimeoutError", () =>
            Ref.update(publishedStateByThreadRef, (publishedStates) => {
              // The relay may have stored this update, so going back to work or ending has to be
              // published again. A live row's own identity stays, also a remote child's.
              if (
                input.heartbeatDue === true ||
                (hasLivePublishedState(publishedStates, threadId) &&
                  !heartbeatDueByWorkingThread.has(threadId))
              ) {
                return publishedStates;
              }
              return new Map(publishedStates).set(
                threadId,
                input.remote === true
                  ? UNCONFIRMED_REMOTE_PUBLISH_IDENTITY
                  : UNCONFIRMED_PUBLISH_IDENTITY,
              );
            }),
          ),
        );

      yield* Effect.logInfo("agent activity publish completed", {
        environmentId,
        threadId,
        ok: response.ok,
        deliveries: deliveryStats(response.deliveries),
      });
    });

    if (cachedRelayClient === undefined) {
      cachedRelayClient = yield* makeRelayClient(relayConfig);
    }

    let trackedChildInputs = false;
    while (true) {
      // Read only this thread; full shell reads would make each activity event scale with all threads.
      const trackedRemoteChildParent = remoteChildParents.get(threadId);
      const threadShell = yield* readAwarenessThread(threadId).pipe(
        Effect.catchCauseIf(
          (cause) => trackedRemoteChildParent !== undefined && !Cause.hasInterruptsOnly(cause),
          (cause) => {
            durableLocalChildParents.set(threadId, trackedRemoteChildParent!);
            return Effect.logWarning(
              "dropping unreadable tracked remote child wait and retaining local veto",
              {
                threadId,
                topLevelThreadId: trackedRemoteChildParent,
                cause: Cause.pretty(cause),
              },
            ).pipe(Effect.as(null));
          },
        ),
      );
      if (threadShell !== null && backgroundOwesResult(threadShell)) {
        backgroundRuns.set(threadId, threadShell.latestRunId);
      }
      if (!trackedChildInputs) {
        trackedChildInputs = true;
        const ownerMemo = new Map<ThreadId, ThreadId | null>();
        yield* trackSubagentRequest(threadId, threadShell, ownerMemo);
        yield* trackRemoteChildWaits(threadId, threadShell, ownerMemo);
        if (
          ((trackedRemoteChildParent !== undefined && threadShell === null) ||
            (threadShell !== null && !isListedThreadLineage(threadShell.lineage))) &&
          !hasLivePublishedState(yield* Ref.get(publishedStateByThreadRef), threadId) &&
          !pendingRemovals.has(threadId) &&
          (threadShell === null ||
            ((!heldCompletions.has(threadId) || threadShell.activeRunId !== null) &&
              !hasSideChatResult(environmentId, threadShell)))
        ) {
          // Subagents and unfinished side chats have no relay rows to clear; per-event tombstones would needlessly redeliver user aggregates.
          // A side chat that resumes during the hold drops the result the relay never saw.
          publishConfirmDeadlines.delete(threadId);
          heldCompletions.delete(threadId);
          return;
        }
      }
      const thread =
        threadShell === null || threadShell.archivedAt !== null
          ? Option.none<AgentAwarenessThread>()
          : Option.some(threadShell);
      const project = Option.isSome(thread)
        ? yield* projects.getById(thread.value.projectId)
        : Option.none<Project>();

      // Layer 1: main's local relay projection, unmodified, computed from main's own shadow state.
      let mainSnapshot = resolveAgentAwarenessRelayPublishSnapshot({
        environmentId,
        thread,
        project,
        pendingSubagentRequest: yield* currentSubagentRequestFor(threadId),
      });
      const latestRunId = threadShell?.latestRunId ?? null;
      if (readRuns.has(threadId)) {
        if (readRuns.get(threadId) !== latestRunId) readRuns.delete(threadId);
        else if (mainSnapshot.state?.phase === "completed") {
          mainSnapshot = { ...mainSnapshot, state: null };
        }
      }
      const mainPublishIdentity = agentAwarenessPublishIdentity(
        mainSnapshot.state,
        mainSnapshot.waitRequestId,
        threadShell?.latestRunId,
      );
      const mainChildWait = mainSnapshot.subagentWait;
      const childAlert = mainChildWait?.child.alert;
      const mainWaitKey =
        mainSnapshot.state !== null && isWaitingPhase(mainSnapshot.state.phase)
          ? waitIdentity(mainSnapshot.state, mainSnapshot.waitRequestId)
          : null;
      const publishedWaits = publishedWaitsByThread.get(threadId) ?? new Map<string, string>();
      const publishedWaitTime = mainWaitKey === null ? undefined : publishedWaits.get(mainWaitKey);
      const mainProjectedState =
        mainSnapshot.state !== null &&
        childAlert !== undefined &&
        childAlert.requestId === mainChildWait?.requestId
          ? { ...mainSnapshot.state, updatedAt: childAlert.updatedAt }
          : mainSnapshot.state !== null && publishedWaitTime !== undefined
            ? { ...mainSnapshot.state, updatedAt: publishedWaitTime }
            : mainSnapshot.state;

      const recordMainWait = () => {
        if (mainProjectedState !== null && mainWaitKey !== null) {
          publishedWaitsByThread.set(
            threadId,
            publishedWaits.set(mainWaitKey, mainProjectedState.updatedAt),
          );
        } else {
          publishedWaitsByThread.delete(threadId);
        }
      };
      const updateMainShadow = () => {
        if (mainProjectedState !== null && mainChildWait !== null) {
          mainChildWait.child.alert = {
            requestId: mainChildWait.requestId,
            updatedAt: mainProjectedState.updatedAt,
          };
        }
        recordMainWait();
      };

      // Layer 2: read all inputs (family discovery, tracked local children, tracked remote
      // children) unconditionally before sampling a single post-read "now", so an earlier clock
      // sample can never skip child reads across a TTL boundary. Any unreadable local child row
      // (in discovery or a targeted read) is a veto, never an absence.
      let discoveryCause: Cause.Cause<
        Effect.Error<ReturnType<typeof seedRemoteWaitingChildrenForRoot>>
      > | null = null;
      let discoveryUnreadable = false;
      let trackedLocalChildren: ReadonlyArray<AgentAwarenessThread> = [];
      let trackedRemoteChildren: ReadonlyArray<AgentAwarenessThread> = [];
      let trackedLocalUnreadable = false;
      let trackedRemoteUnreadable = false;
      if (Option.isSome(thread) && Option.isSome(project)) {
        const hasRemoteWaitCandidate =
          (thread.value.remotePendingRequests?.length ?? 0) > 0 ||
          hasTrackedRemoteChildFor(threadId);
        if (
          isListedThreadLineage(thread.value.lineage) &&
          ((!allRemoteChildrenSeeded &&
            !seededRemoteRootThreadIds.has(thread.value.lineage.rootThreadId)) ||
            hasRemoteWaitCandidate)
        ) {
          const seedExit = yield* Effect.exit(
            seedRemoteWaitingChildrenForRoot(thread.value, { force: hasRemoteWaitCandidate }),
          );
          if (Exit.isFailure(seedExit)) {
            if (Cause.hasInterruptsOnly(seedExit.cause)) {
              return yield* Effect.failCause(seedExit.cause);
            }
            discoveryCause = seedExit.cause;
          } else {
            discoveryUnreadable = seedExit.value;
          }
        }
        const localRead = yield* readTrackedLocalChildrenFor(threadId);
        trackedLocalChildren = localRead.children;
        trackedLocalUnreadable = localRead.hasUnreadable;
        const remoteRead = yield* readTrackedRemoteChildrenFor(threadId);
        trackedRemoteChildren = remoteRead.children;
        trackedRemoteUnreadable = remoteRead.hasUnreadable;
      }

      const publishedStateByThread = yield* Ref.get(publishedStateByThreadRef);
      const relayMayHoldRow =
        hasLivePublishedState(publishedStateByThread, threadId) || pendingRemovals.has(threadId);
      const evalNow = yield* DateTime.now;
      const nowMs = evalNow.epochMilliseconds;

      let remoteLayer: {
        readonly state: RelayAgentActivityState;
        readonly publishIdentity: string;
      } | null = null;
      if (Option.isSome(thread) && Option.isSome(project)) {
        const parentLocalWaitIsLive = hasLiveParentLocalWait(thread.value, nowMs);
        const hasUnreadableLocalChild =
          discoveryUnreadable || trackedLocalUnreadable || trackedRemoteUnreadable;
        if (!parentLocalWaitIsLive && !hasUnreadableLocalChild && discoveryCause !== null) {
          return yield* Effect.failCause(discoveryCause);
        }
        const mainLocalStateIsLive =
          parentLocalWaitIsLive ||
          hasUnreadableLocalChild ||
          trackedLocalChildren.some((child) => durableLocalChildWaitIsLive(child, nowMs));
        if (!mainLocalStateIsLive) {
          const primaryLiveRemote = selectPrimaryLiveRemoteFromThreads(
            thread.value,
            trackedRemoteChildren,
            nowMs,
          );
          if (primaryLiveRemote !== null) {
            const projected = projectThreadAwarenessV2({
              environmentId,
              project: project.value,
              thread: {
                ...thread.value,
                remotePendingRequest: null,
                pendingRuntimeRequest: null,
                pendingBackgroundTasks: (thread.value.pendingBackgroundTasks ?? []).filter(
                  (task) => task.needsUserAction !== true,
                ),
              },
              pendingSubagentRequest: primaryLiveRemote,
            });
            const remoteState =
              projected === null
                ? null
                : sanitizeRelayAgentActivityState({
                    ...projected,
                    updatedAt: DateTime.formatIso(primaryLiveRemote.updatedAt),
                  });
            if (remoteState !== null && !isExpiredAgentActivityState(remoteState, nowMs)) {
              remoteLayer = {
                state: remoteState,
                publishIdentity: remoteAwarenessPublishIdentity(remoteState, primaryLiveRemote),
              };
            }
          }
        }
      }

      const remoteLayerActive = remoteLayer !== null;
      const effectiveReason = mainSnapshot.reason;
      const effectiveProjectId = mainSnapshot.projectId;
      let effectiveProjectedState = remoteLayer !== null ? remoteLayer.state : mainProjectedState;
      const effectivePublishIdentity =
        remoteLayer !== null ? remoteLayer.publishIdentity : mainPublishIdentity;

      if (
        (effectiveProjectedState?.phase === "completed" ||
          effectiveProjectedState?.phase === "failed") &&
        !relayMayHoldRow
      ) {
        if (Option.isNone(thread) || !terminalWorkSinceStart(thread.value, startedAt)) {
          publishedWaitsByThread.delete(threadId);
          return;
        }
      }
      const heartbeatDue =
        !remoteLayerActive &&
        heartbeatDueByWorkingThread.get(threadId) === true &&
        isHeartbeatPhase(effectiveProjectedState?.phase) &&
        publishedStateByThread.get(threadId) === effectivePublishIdentity;
      const endConfirmation = () => {
        publishConfirmDeadlines.delete(threadId);
        // The next run can end without a word, so a result nobody has read outlives its start.
        const held = heldCompletions.get(threadId);
        const nextRunWorks =
          held?.runId !== latestRunId && isHeartbeatPhase(effectiveProjectedState?.phase);
        if (held?.holdUntilMs === undefined || !nextRunWorks) heldCompletions.delete(threadId);
      };
      if (
        publishedStateByThread.get(threadId) === effectivePublishIdentity &&
        !heartbeatDue &&
        // After an earlier clear, a held completion still has to alert and a result the relay may
        // hold still has to clear.
        !(
          effectiveProjectedState === null &&
          (heldCompletions.has(threadId) || pendingRemovals.has(threadId))
        )
      ) {
        // Keep main's shadow state updated on every event even while the remote layer publishes.
        if (remoteLayerActive) {
          updateMainShadow();
        } else if (mainWaitKey === null) {
          publishedWaitsByThread.delete(threadId);
        }
        // Clear moot deadlines so later transient nulls cannot skip their deferral window.
        endConfirmation();
        yield* setPendingRemoval(threadId, false);
        yield* Effect.logDebug("agent activity publish skipped; projected state unchanged", {
          environmentId,
          threadId,
          reason: effectiveReason,
        });
        return;
      }

      // Confirm tombstones over live state to avoid removing active cards.
      // Confirm completion: a run can end moments before its continuation starts, and the relay
      // alerts on every move into completed.
      const isTerminalOrRemoved =
        effectiveProjectedState === null ||
        effectiveProjectedState.phase === "completed" ||
        effectiveProjectedState.phase === "failed";
      // A running side chat publishes nothing, so its old result clears at once: the relay alerts
      // only on a move into a result, and a quick next run would otherwise stay silent.
      const sideChatResumed =
        Option.isSome(thread) &&
        thread.value.lineage.sideChat === true &&
        thread.value.activeRunId !== null;
      const requiresConfirmation =
        effectiveProjectedState === null
          ? !sideChatResumed
          : effectiveProjectedState.phase === "completed";
      if (isTerminalOrRemoved && relayMayHoldRow) {
        yield* setPendingRemoval(threadId, true);
      }
      if (requiresConfirmation) {
        let held = heldCompletions.get(threadId);
        if (
          effectiveProjectedState?.phase === "completed" &&
          Option.isSome(thread) &&
          held?.runId !== latestRunId
        ) {
          held = holdCompletion(
            thread.value,
            effectiveProjectId,
            effectiveProjectedState,
            held,
            nowMs,
          );
          heldCompletions.set(threadId, held);
        }
        // What to alert, which the thread can hide: its next run said nothing, or it was settled. A
        // quiet run usually settles the thread too, so it is checked first.
        // Other queued or silent runs also project to null, and those replace the result.
        const hidden =
          effectiveProjectedState !== null || held === undefined || Option.isNone(thread)
            ? null
            : held.holdUntilMs !== undefined &&
                held.runId !== latestRunId &&
                thread.value.latestRunQuiet === true
              ? held.state
              : thread.value.settledOverride === "settled"
                ? resolveAgentAwarenessRelayPublishSnapshot({
                    environmentId,
                    thread: Option.some({ ...thread.value, settledOverride: null }),
                    project,
                    pendingSubagentRequest: null,
                  }).state
                : null;
        const completion =
          effectiveProjectedState?.phase === "completed"
            ? effectiveProjectedState
            : hidden?.phase === "completed"
              ? hidden
              : null;

        if (completion === null || held?.holdUntilMs === undefined) {
          const deadline = publishConfirmDeadlines.get(threadId);
          if (deadline === undefined) {
            publishConfirmDeadlines.set(threadId, nowMs + 5_000);
            yield* Effect.logInfo("agent activity publish deferred pending confirmation", {
              environmentId,
              threadId,
              reason: effectiveReason,
              statePhase: effectiveProjectedState?.phase ?? null,
              shell: describeThreadShellForAwareness(thread),
            });
            yield* schedulePublishConfirm(threadId);
            return;
          }
          if (nowMs < deadline) {
            return;
          }
          yield* Effect.logInfo("agent activity deferred publish confirmed", {
            environmentId,
            threadId,
            reason: effectiveReason,
            statePhase: effectiveProjectedState?.phase ?? null,
            shell: describeThreadShellForAwareness(thread),
          });
        }

        if (completion !== null && held !== undefined && Option.isSome(thread)) {
          const wait = yield* phoneAlertWait(thread.value, held, nowMs);
          if (wait === "read") {
            // Clear the card through a fresh pass, which sees the run as read.
            readRuns.set(threadId, latestRunId);
            heldCompletions.delete(threadId);
            publishConfirmDeadlines.set(threadId, nowMs);
            yield* setPendingRemoval(threadId, true);
            yield* enqueueTopLevelPublish(threadId);
            return;
          }
          if (wait === "hold") {
            publishConfirmDeadlines.delete(threadId);
            // A restart loses the hold, and the removal list then sends the result.
            yield* setPendingRemoval(threadId, true);
            return;
          }
          const alert =
            held.releasedAt === undefined
              ? completion
              : { ...completion, updatedAt: held.releasedAt };
          if (effectiveProjectedState === null) {
            // Alert the hidden completion, then clear the card on a new window.
            yield* setPendingRemoval(threadId, true);
            yield* publishState({
              projectId: held.projectId,
              state: alert,
              reason: effectiveReason,
            }).pipe(withRelayClientTracing);
            heldCompletions.delete(threadId);
            heartbeatDueByWorkingThread.delete(threadId);
            publishedWaitsByThread.delete(threadId);
            publishConfirmDeadlines.set(threadId, nowMs + 5_000);
            yield* Ref.update(publishedStateByThreadRef, (publishedStates) =>
              new Map(publishedStates).set(
                threadId,
                agentAwarenessPublishIdentity(alert, null, held.runId),
              ),
            );
            yield* schedulePublishConfirm(threadId);
            return;
          }
          effectiveProjectedState = alert;
        }
      } else {
        endConfirmation();
      }

      if (effectiveReason === "thread-not-found") {
        yield* Effect.logDebug("publishing agent activity tombstone; thread not found", {
          environmentId,
          threadId,
        });
      } else if (effectiveReason === "project-not-found") {
        yield* Effect.logDebug("publishing agent activity tombstone; project not found", {
          environmentId,
          threadId,
          projectId: effectiveProjectId,
        });
      }

      // A fresh time makes the relay push again, which renews the activity's stale date.
      const state =
        heartbeatDue && effectiveProjectedState !== null
          ? { ...effectiveProjectedState, updatedAt: DateTime.formatIso(evalNow) }
          : effectiveProjectedState;
      const proof = yield* makePublishProof({
        relayIssuer: relayConfig.issuer,
        environmentId,
        threadId,
        state,
        jti: yield* random.uuidV4(),
        now: evalNow,
      }).pipe(Effect.provideService(EnvironmentSigningKey, signingKey));
      if (remoteLayerActive && state !== null) {
        // Recheck remote expiry after async signing, immediately before transport; if expired,
        // re-evaluate from scratch with fresh reads and a new single "now" sample.
        const postSignNow = yield* DateTime.now;
        if (isExpiredAgentActivityState(state, postSignNow.epochMilliseconds)) {
          continue;
        }
      }
      // Recorded before the send, so a lost answer keeps the wait's first alert time.
      if (!remoteLayerActive) recordMainWait();
      // The relay may keep a result even if its answer is lost, so the next run still clears it.
      if (isTerminalOrRemoved && state !== null) yield* setPendingRemoval(threadId, true);
      yield* publishState({
        projectId: effectiveProjectId,
        state,
        reason: effectiveReason,
        proof,
        heartbeatDue,
        remote: remoteLayerActive,
      }).pipe(withRelayClientTracing);
      endConfirmation();
      if (remoteLayerActive) {
        heartbeatDueByWorkingThread.delete(threadId);
        updateMainShadow();
      } else {
        if (state !== null && mainChildWait !== null) {
          mainChildWait.child.alert = {
            requestId: mainChildWait.requestId,
            updatedAt: state.updatedAt,
          };
        }
        if (isHeartbeatPhase(state?.phase)) {
          heartbeatDueByWorkingThread.set(threadId, false);
        } else {
          heartbeatDueByWorkingThread.delete(threadId);
        }
      }
      yield* Ref.update(publishedStateByThreadRef, (publishedStates) =>
        new Map(publishedStates).set(threadId, effectivePublishIdentity),
      );
      yield* setPendingRemoval(threadId, false);
      return;
    }
  });

  const holdCompletion = (
    thread: AgentAwarenessThread,
    projectId: string | null,
    state: RelayAgentActivityState,
    previous: HeldCompletion | undefined,
    nowMs: number,
  ): HeldCompletion => {
    const completedAtMs =
      thread.latestRunCompletedAt == null
        ? nowMs
        : DateTime.toEpochMillis(thread.latestRunCompletedAt);
    const fromBackground = backgroundRuns.get(thread.id) === thread.latestRunId;
    const restarted = !fromBackground && completedAtMs <= startedAt;
    return {
      runId: thread.latestRunId,
      projectId,
      state,
      // Other updates can follow a turn, and clients hold back the visit for those. After a restart
      // the result may have come from background work, so a repeat alert beats a lost one.
      resultAtMs:
        fromBackground || restarted ? DateTime.toEpochMillis(thread.updatedAt) : completedAtMs,
      restarted,
      dueMs:
        previous?.holdUntilMs === undefined || resultReadSince(thread, previous.resultAtMs)
          ? null
          : previous.holdUntilMs,
    };
  };

  /** Whether a confirmed completion waits for a computer user to read it, was read, or alerts now. */
  const phoneAlertWait = Effect.fnUntraced(function* (
    thread: AgentAwarenessThread,
    held: HeldCompletion,
    nowMs: number,
  ) {
    const resultAgeMs = nowMs - held.resultAtMs;
    if (held.holdUntilMs === undefined) {
      const restarted = held.restarted && resultAgeMs < RESTARTED_ALERT_MAX_AGE_MS;
      // The relay stays silent for an older result, such as one replayed to a new link.
      if (!restarted && resultAgeMs >= PHONE_ALERT_HOLD_MS) return "alert";
      if (!(yield* holdPhoneAlerts)) return "alert";
      if (!restarted && !(yield* atComputer)) return "alert";
      held.holdUntilMs = restarted
        ? nowMs
        : Math.min(held.dueMs ?? Infinity, held.resultAtMs + PHONE_ALERT_HOLD_MS);
      if (nowMs < held.holdUntilMs && !resultReadSince(thread, held.resultAtMs)) {
        yield* Effect.logInfo("phone alert held while the user is at a computer", {
          threadId: thread.id,
        });
        yield* schedulePublishConfirm(thread.id, held.holdUntilMs - nowMs);
        return "hold";
      }
    }
    const read = resultReadSince(thread, held.resultAtMs);
    if (!read && nowMs < held.holdUntilMs) return "hold";
    if (held.releasedAt === undefined) {
      yield* Effect.logInfo("phone alert hold ended", {
        threadId: thread.id,
        outcome: read ? "read" : "sent",
        atComputer: yield* atComputer,
      });
    }
    if (read) return "read";
    held.releasedAt ??= DateTime.formatIso(DateTime.makeUnsafe(nowMs));
    return "alert";
  });

  const readAwarenessThread = (threadId: ThreadId) =>
    threads
      .getAgentAwarenessSnapshot(threadId)
      .pipe(Effect.map((snapshot) => snapshot.threads[0] ?? null));

  // The subagent helpers below are untraced: they run per event inside
  // publishThreadUnsafe, whose span already covers them.
  const waitingUser = Effect.fnUntraced(function* (thread: AgentAwarenessThread | null) {
    if (thread === null || thread.archivedAt !== null) return null;
    const wait = subagentUserWait(thread);
    if (wait !== null) return { ...wait, withCaptain: false };
    const question = subagentQuestion(thread);
    const { parentThreadId } = thread.lineage;
    if (question === null || parentThreadId === null) return null;
    const parent = yield* readAwarenessThread(parentThreadId);
    if (parent?.captain == null) return null;
    const withCaptain = captainMayAnswer(parent, question.createdAt);
    return { id: question.id, waitsForInput: true, withCaptain };
  });

  const findTopLevelThreadId = Effect.fnUntraced(function* (
    child: AgentAwarenessThread,
    knownById?: ReadonlyMap<ThreadId, AgentAwarenessThread>,
  ) {
    const seen = new Set<ThreadId>([child.id]);
    let current: AgentAwarenessThread | null = child;
    while (current !== null && rollsUpToParentAwareness(current.lineage)) {
      const parentId: ThreadId | null = current.lineage.parentThreadId;
      if (parentId === null || seen.has(parentId)) return null;
      seen.add(parentId);
      current = knownById?.get(parentId) ?? (yield* readAwarenessThread(parentId));
    }
    return current?.id ?? null;
  });

  const resolveChildOwnerThreadId = Effect.fnUntraced(function* (
    child: AgentAwarenessThread,
    knownById?: ReadonlyMap<ThreadId, AgentAwarenessThread>,
    ownerMemo?: Map<ThreadId, ThreadId | null>,
  ) {
    if (ownerMemo?.has(child.id)) {
      return ownerMemo.get(child.id) ?? null;
    }
    if (child.ownerThreadId !== undefined) {
      const owner =
        child.ownerThreadId !== null && child.ownerThreadId !== child.id
          ? child.ownerThreadId
          : null;
      ownerMemo?.set(child.id, owner);
      return owner;
    }
    const withOwner = yield* threads
      .getAgentAwarenessSnapshot(child.id, { includeOwner: true })
      .pipe(
        Effect.map((snapshot) => snapshot.threads[0]?.ownerThreadId),
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          () => Effect.undefined,
        ),
      );
    if (withOwner !== undefined) {
      const owner = withOwner !== null && withOwner !== child.id ? withOwner : null;
      ownerMemo?.set(child.id, owner);
      return owner;
    }
    const owner = yield* findTopLevelThreadId(child, knownById).pipe(
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterruptsOnly(cause),
        (cause) =>
          Effect.logWarning("skipping waiting child whose parent chain could not be read", {
            threadId: child.id,
            parentThreadId: child.lineage.parentThreadId,
            cause: Cause.pretty(cause),
          }).pipe(Effect.as(null)),
      ),
    );
    ownerMemo?.set(child.id, owner);
    return owner;
  });

  const trackSubagentRequest = Effect.fnUntraced(function* (
    threadId: ThreadId,
    threadShell: AgentAwarenessThread | null,
    ownerMemo?: Map<ThreadId, ThreadId | null>,
  ) {
    const requestId = (yield* waitingUser(threadShell))?.id;
    const previous = subagentRequests.get(threadId);
    const hasDurableLocalWait = hasAnyLocalChildWait(threadShell);
    const previousDurableParent = durableLocalChildParents.get(threadId);
    // An unchanged wait still republishes its parent: a relink catch-up reaches it only here.
    if (threadShell === null || requestId === undefined) {
      if (hasDurableLocalWait && threadShell !== null) {
        const topLevelThreadId = yield* resolveChildOwnerThreadId(
          threadShell,
          undefined,
          ownerMemo,
        );
        if (topLevelThreadId !== null) {
          durableLocalChildParents.set(threadId, topLevelThreadId);
          if (previous !== undefined) {
            subagentRequests.delete(threadId);
          }
          if (previousDurableParent !== undefined && previousDurableParent !== topLevelThreadId) {
            yield* enqueueTopLevelPublish(previousDurableParent);
          }
          yield* enqueueTopLevelPublish(topLevelThreadId);
          return;
        }
      }
      durableLocalChildParents.delete(threadId);
      if (previous !== undefined) {
        subagentRequests.delete(threadId);
        yield* enqueueTopLevelPublish(previous.topLevelThreadId);
        return;
      }
      if (previousDurableParent !== undefined) {
        yield* enqueueTopLevelPublish(previousDurableParent);
      }
      return;
    }
    const findTop = findTopLevelThreadId(threadShell);
    const topLevelThreadId = yield* previous === undefined
      ? findTop.pipe(
          Effect.tapCause((cause) => {
            if (Cause.hasInterruptsOnly(cause) || !hasDurableLocalWait) {
              return Effect.void;
            }
            return resolveChildOwnerThreadId(threadShell, undefined, ownerMemo).pipe(
              Effect.flatMap((fallbackOwner) => {
                if (fallbackOwner === null) return Effect.void;
                durableLocalChildParents.set(threadId, fallbackOwner);
                return enqueueTopLevelPublish(fallbackOwner);
              }),
            );
          }),
        )
      : findTop.pipe(
          // The parent chain was readable before: an unreadable one now keeps that owner.
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            () => Effect.succeed(previous.topLevelThreadId),
          ),
        );
    // A move to or from a captain gives a waiting thread another top.
    if (previous !== undefined && previous.topLevelThreadId !== topLevelThreadId) {
      subagentRequests.delete(threadId);
      durableLocalChildParents.delete(threadId);
      yield* enqueueTopLevelPublish(previous.topLevelThreadId);
    }
    ownerMemo?.set(threadId, topLevelThreadId);
    if (topLevelThreadId === null) return;
    if (!subagentRequests.has(threadId)) subagentRequests.set(threadId, { topLevelThreadId });
    durableLocalChildParents.set(threadId, topLevelThreadId);
    yield* enqueueTopLevelPublish(topLevelThreadId);
  });

  // The map can miss a child's update while publishing is off or the relay is
  // unlinked, so each waiting child is re-read before its parent is published.
  const currentSubagentRequestFor = Effect.fnUntraced(function* (topLevelThreadId: ThreadId) {
    let pending: SubagentWait | null = null;
    for (const [childId, entry] of subagentRequests) {
      if (entry.topLevelThreadId !== topLevelThreadId) continue;
      const child = yield* readAwarenessThread(childId);
      const wait = yield* waitingUser(child);
      if (child === null || wait === null) {
        subagentRequests.delete(childId);
        continue;
      }
      // The end of the captain's turn publishes it again. What it left to the user once stays theirs
      // until the server restarts.
      if (wait.withCaptain && entry.alert?.requestId !== wait.id) continue;
      // The newest wait is the one to announce.
      if (pending === null || DateTime.isGreaterThan(child.updatedAt, pending.updatedAt)) {
        pending = {
          child: entry,
          requestId: wait.id,
          updatedAt: child.updatedAt,
          waitsForInput: wait.waitsForInput,
        };
      }
    }
    return pending;
  });

  const hasTrackedRemoteChildFor = (topLevelThreadId: ThreadId): boolean => {
    for (const trackedTopLevelThreadId of remoteChildParents.values()) {
      if (trackedTopLevelThreadId === topLevelThreadId) return true;
    }
    return false;
  };

  const recordRemoteWaitingChildren = Effect.fnUntraced(function* (
    candidates: ReadonlyArray<AgentAwarenessThread>,
    knownThreads: ReadonlyArray<AgentAwarenessThread> = candidates,
  ) {
    const knownById = new Map<ThreadId, AgentAwarenessThread>();
    for (const thread of knownThreads) knownById.set(thread.id, thread);
    for (const thread of candidates) knownById.set(thread.id, thread);
    for (const candidate of candidates) {
      if (!rollsUpToParentAwareness(candidate.lineage)) continue;
      const hasRemoteWait =
        candidate.archivedAt === null && (candidate.remotePendingRequests?.length ?? 0) > 0;
      const hasLocalWait = hasAnyLocalChildWait(candidate);
      if (!hasRemoteWait) {
        remoteChildParents.delete(candidate.id);
      }
      if (!hasLocalWait) {
        durableLocalChildParents.delete(candidate.id);
      }
      if (!hasRemoteWait && !hasLocalWait) continue;
      const topLevelThreadId = yield* resolveChildOwnerThreadId(candidate, knownById);
      if (topLevelThreadId === null) {
        remoteChildParents.delete(candidate.id);
        durableLocalChildParents.delete(candidate.id);
        continue;
      }
      if (hasRemoteWait) {
        remoteChildParents.set(candidate.id, topLevelThreadId);
      }
      if (hasLocalWait) {
        durableLocalChildParents.set(candidate.id, topLevelThreadId);
      }
    }
  });

  // Layer 2 reads store-backed local child waits before deciding whether a remote wait may
  // publish, without pre-seeding Layer 1's subagentRequests (so local-only catch-up matches main).
  // Any failure to read or decode a local child is a veto, never an absence.
  const readTrackedLocalChildrenFor = Effect.fnUntraced(function* (topLevelThreadId: ThreadId) {
    const children: Array<AgentAwarenessThread> = [];
    let hasUnreadable = false;
    for (const [childId, trackedTopLevelThreadId] of durableLocalChildParents) {
      if (trackedTopLevelThreadId !== topLevelThreadId) continue;
      const childExit = yield* Effect.exit(readAwarenessThread(childId));
      if (Exit.isFailure(childExit)) {
        if (Cause.hasInterruptsOnly(childExit.cause)) {
          return yield* Effect.failCause(childExit.cause);
        }
        hasUnreadable = true;
        yield* Effect.logWarning("treating unreadable tracked local child as live local veto", {
          topLevelThreadId,
          childId,
          cause: Cause.pretty(childExit.cause),
        });
        continue;
      }
      const child = childExit.value;
      if (child === null || !hasAnyLocalChildWait(child)) {
        durableLocalChildParents.delete(childId);
        continue;
      }
      children.push(child);
    }
    return { children, hasUnreadable };
  });

  const readTrackedRemoteChildrenFor = Effect.fnUntraced(function* (topLevelThreadId: ThreadId) {
    const children: Array<AgentAwarenessThread> = [];
    let hasUnreadable = false;
    for (const [childId, trackedTopLevelThreadId] of remoteChildParents) {
      if (trackedTopLevelThreadId !== topLevelThreadId) continue;
      const childExit = yield* Effect.exit(readAwarenessThread(childId));
      if (Exit.isFailure(childExit)) {
        if (Cause.hasInterruptsOnly(childExit.cause)) {
          return yield* Effect.failCause(childExit.cause);
        }
        hasUnreadable = true;
        remoteChildParents.delete(childId);
        durableLocalChildParents.set(childId, topLevelThreadId);
        yield* Effect.logWarning(
          "dropping unreadable tracked remote child wait and retaining local veto",
          {
            topLevelThreadId,
            childId,
            cause: Cause.pretty(childExit.cause),
          },
        );
        continue;
      }
      const child = childExit.value;
      if (
        child === null ||
        child.archivedAt !== null ||
        (child.remotePendingRequests?.length ?? 0) === 0
      ) {
        remoteChildParents.delete(childId);
        continue;
      }
      children.push(child);
    }
    return { children, hasUnreadable };
  });

  const selectPrimaryLiveRemoteFromThreads = (
    parentThread: AgentAwarenessThread,
    remoteChildren: ReadonlyArray<AgentAwarenessThread>,
    nowMs: number,
  ): SubagentRequestAwareness | null => {
    const byRequestId = new Map<string, SubagentRequestAwareness>();
    const consider = (wait: SubagentRequestAwareness) => {
      if (isExpiredWait(wait, nowMs)) return;
      const existing = byRequestId.get(wait.requestId);
      if (existing === undefined || DateTime.isGreaterThan(wait.updatedAt, existing.updatedAt)) {
        byRequestId.set(wait.requestId, wait);
      }
    };
    for (const request of liveRemotePendingRequests(parentThread, nowMs)) {
      consider(request);
    }
    for (const child of remoteChildren) {
      for (const wait of remoteChildWaits(child, nowMs)) {
        consider(wait);
      }
    }
    return selectPrimaryLiveRemoteWait([...byRequestId.values()]);
  };

  const seedRemoteWaitingChildrenForRoot = Effect.fnUntraced(function* (
    parentThread: AgentAwarenessThread,
    options?: { readonly force?: boolean },
  ) {
    const rootThreadId = parentThread.lineage.rootThreadId;
    if (
      options?.force !== true &&
      (allRemoteChildrenSeeded || seededRemoteRootThreadIds.has(rootThreadId))
    ) {
      return false;
    }
    const activitySnapshot = yield* threads.getAgentAwarenessSnapshot(undefined, { rootThreadId });
    yield* recordRemoteWaitingChildren(activitySnapshot.threads, [parentThread]);
    const unreadableThreads = activitySnapshot.unreadableThreads ?? [];
    let hasUnreadableForThisParent = false;
    for (const unreadable of unreadableThreads) {
      if (unreadable.ownerThreadId === null || unreadable.ownerThreadId === unreadable.threadId) {
        durableLocalChildParents.delete(unreadable.threadId);
        remoteChildParents.delete(unreadable.threadId);
        continue;
      }
      if (unreadable.ownerThreadId === parentThread.id) {
        hasUnreadableForThisParent = true;
      }
      durableLocalChildParents.set(unreadable.threadId, unreadable.ownerThreadId);
      remoteChildParents.delete(unreadable.threadId);
    }
    seededRemoteRootThreadIds.add(rootThreadId);
    return hasUnreadableForThisParent;
  });

  const trackRemoteChildWaits = Effect.fnUntraced(function* (
    threadId: ThreadId,
    threadShell: AgentAwarenessThread | null,
    ownerMemo?: Map<ThreadId, ThreadId | null>,
  ) {
    const nowMs = (yield* DateTime.now).epochMilliseconds;
    const waits = remoteChildWaits(threadShell, nowMs);
    const previousTopLevelThreadId = remoteChildParents.get(threadId);
    // An unchanged wait still republishes its parent: a relink catch-up reaches it only here.
    if (threadShell === null || waits.length === 0) {
      if (previousTopLevelThreadId === undefined) return;
      remoteChildParents.delete(threadId);
      yield* enqueueTopLevelPublish(previousTopLevelThreadId);
      return;
    }
    const topLevelThreadId = yield* resolveChildOwnerThreadId(threadShell, undefined, ownerMemo);
    if (topLevelThreadId === null) {
      if (previousTopLevelThreadId !== undefined) {
        remoteChildParents.delete(threadId);
        yield* enqueueTopLevelPublish(previousTopLevelThreadId);
      }
      return;
    }
    remoteChildParents.set(threadId, topLevelThreadId);
    if (previousTopLevelThreadId !== undefined && previousTopLevelThreadId !== topLevelThreadId) {
      yield* enqueueTopLevelPublish(previousTopLevelThreadId);
    }
    yield* enqueueTopLevelPublish(topLevelThreadId);
  });

  const processThreadPublish = Effect.fnUntraced(function* (threadId: ThreadId) {
    const generation = linkGeneration;
    const retry = publishRetries.get(threadId);
    if (retry?.timer !== undefined) {
      const timer = retry.timer;
      retry.timer = undefined;
      yield* Fiber.interrupt(timer);
    }
    if ((yield* Clock.currentTimeMillis) < publishPausedUntilMs) {
      pausedThreads.add(threadId);
      return yield* cancelPublishRetry(threadId);
    }
    yield* publishThreadUnsafe(threadId).pipe(
      Effect.tap(() => cancelPublishRetry(threadId)),
      Effect.catchCause((cause) => {
        if (Cause.hasInterruptsOnly(cause) || generation !== linkGeneration) return Effect.void;
        const error = Cause.findErrorOption(cause);
        const rejectedCredential = publishedRelayConfig?.environmentCredential;
        if (
          rejectedCredential !== undefined &&
          Option.isSome(error) &&
          isRelayAuthInvalidError(error.value) &&
          error.value.reason === "not_authorized"
        ) {
          rejectedEnvironmentCredential = rejectedCredential;
          return Effect.logWarning(
            "T3 Connect rejected this environment's link; agent activity publishing stops until it is linked again",
          ).pipe(Effect.andThen(cancelPublishRetries));
        }
        if (Option.isSome(error) && isRelayPublishRateLimitedError(error.value)) {
          return pausePublishing(threadId, error.value.retryAfterSeconds);
        }
        return Effect.logWarning("agent activity publish failed", {
          threadId,
          cause: Cause.pretty(cause),
        }).pipe(Effect.andThen(schedulePublishRetry(threadId)));
      }),
      Effect.withSpan("AgentAwarenessRelay.publishThread"),
    );
    // The link was forgotten while this publish ran, so what it recorded belongs to no link.
    if (generation !== linkGeneration) yield* forgetLink;
  });

  const worker = yield* makeAgentAwarenessPublishWorker(processThreadPublish);
  const enqueueThreadPublish = (threadId: ThreadId) =>
    cancelPublishRetry(threadId).pipe(Effect.andThen(worker.enqueue(threadId)));
  enqueueTopLevelPublish = enqueueThreadPublish;
  const publishThread: AgentAwarenessRelay["Service"]["publishThread"] = (threadId) =>
    enqueueThreadPublish(threadId).pipe(Effect.andThen(worker.drain));

  schedulePublishRetry = Effect.fnUntraced(function* (threadId: ThreadId) {
    const attempts = publishRetries.get(threadId)?.attempts ?? 0;
    const delayMs =
      RELAY_AGENT_ACTIVITY_RETRY_DELAYS_MS[attempts] ?? RELAY_AGENT_ACTIVITY_STEADY_RETRY_DELAY_MS;
    if (attempts === RELAY_AGENT_ACTIVITY_RETRY_DELAYS_MS.length) {
      yield* Effect.logWarning(
        "agent activity publish retry budget exhausted; retrying every minute",
        {
          threadId,
        },
      );
    }
    const retry = {
      attempts: attempts + 1,
      timer: undefined as Fiber.Fiber<void> | undefined,
    };
    publishRetries.set(threadId, retry);
    const timer = yield* Effect.sleep(delayMs).pipe(
      Effect.andThen(
        Effect.suspend(() => {
          if (publishRetries.get(threadId) !== retry) return Effect.void;
          retry.timer = undefined;
          return worker.enqueue(threadId);
        }),
      ),
      Effect.forkIn(scope),
    );
    if (publishRetries.get(threadId) !== retry) {
      yield* Fiber.interrupt(timer);
    } else {
      retry.timer = timer;
    }
  });

  const publishActiveThreadsUnsafe = Effect.gen(function* () {
    const relayUrl = yield* readSecretString(RELAY_URL_SECRET).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (!relayUrl) {
      yield* Effect.logDebug("agent activity snapshot skipped; relay link credentials unavailable");
      return "unlinked" as const;
    }
    const publishAgentActivity = yield* readPublishAgentActivityEnabled.pipe(
      Effect.orElseSucceed(() => false),
    );
    if (!publishAgentActivity) {
      yield* Effect.logDebug("agent activity snapshot skipped; publication disabled");
      return "disabled" as const;
    }
    const relayConfig = yield* readRelayConfig.pipe(Effect.orElseSucceed(() => null));
    if (!relayConfig) {
      yield* Effect.logDebug("agent activity snapshot skipped; relay link credentials unavailable");
      return "unlinked" as const;
    }
    const environmentId = yield* serverEnvironment.getEnvironmentId;
    const projectSnapshot = yield* projects.snapshot;
    const activitySnapshot = yield* threads.getAgentAwarenessSnapshot(undefined, {
      completedAfter: DateTime.formatIso(DateTime.makeUnsafe(startedAt)),
    });
    yield* recordRemoteWaitingChildren(activitySnapshot.threads);
    allRemoteChildrenSeeded = true;
    const activeThreadIds = new Set([
      ...resolveAgentAwarenessRelayActiveThreadIds({
        environmentId,
        startedAt,
        nowMs: (yield* DateTime.now).epochMilliseconds,
        projects: projectSnapshot.projects,
        threads: activitySnapshot.threads,
      }),
      ...pendingRemovals,
    ]);
    if (activeThreadIds.size === 0) {
      yield* Effect.logDebug("agent activity snapshot has no publishable threads");
      return "published" as const;
    }
    yield* Effect.logInfo("publishing active agent activity snapshot", {
      count: activeThreadIds.size,
    });
    yield* Effect.forEach(activeThreadIds, enqueueThreadPublish, { discard: true });
    yield* worker.drain;
    return "published" as const;
  });

  // Many environments never link, so while unlinked the retry backs off from 5
  // s to 60 s. A linked environment keeps the 5 s retry, because `t3 connect
  // publish` can turn publishing on from another process. Keep this untraced:
  // an unlinked environment can retry for the lifetime of the process.
  const publishActiveThreadsWhenConfigured = Effect.fnUntraced(function* (
    logEnabledWhenReady: boolean,
  ) {
    let unlinkedRetryDelayMs = 5_000;
    while (true) {
      const result = yield* catchUpIdle.close.pipe(
        Effect.andThen(publishActiveThreadsUnsafe),
        Effect.orElseSucceed(() => "failed" as const),
        Effect.tap((outcome) => {
          if (outcome !== "published" || !logEnabledWhenReady) return Effect.void;
          return readRelayConfig.pipe(
            Effect.orElseSucceed(() => null),
            Effect.flatMap((relayConfig) =>
              Effect.logInfo("agent activity publishing enabled after link reconciliation", {
                relayUrl: relayConfig?.url,
              }),
            ),
          );
        }),
        Effect.ensuring(catchUpIdle.open),
      );
      if (result === "published") {
        logEnabledWhenReady = false;
        unlinkedRetryDelayMs = 5_000;
        yield* Queue.take(catchUpRequests);
        continue;
      }
      const retryDelayMs = result === "unlinked" ? unlinkedRetryDelayMs : 5_000;
      yield* Effect.race(Effect.sleep(retryDelayMs), Queue.take(catchUpRequests));
      if (result === "unlinked") {
        unlinkedRetryDelayMs = Math.min(unlinkedRetryDelayMs * 2, 60_000);
      }
    }
  });

  schedulePublishConfirm = (threadId, delayMs = 5_000) => {
    const generation = linkGeneration;
    return Effect.forkIn(
      Effect.sleep(delayMs).pipe(
        Effect.andThen(
          Effect.suspend(() =>
            generation === linkGeneration ? worker.enqueue(threadId) : Effect.void,
          ),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("deferred agent activity confirmation failed", {
            threadId,
            cause: Cause.pretty(cause),
          }),
        ),
      ),
      scope,
    ).pipe(Effect.asVoid);
  };

  const start: AgentAwarenessRelay["Service"]["start"] = Effect.fn("AgentAwarenessRelay.start")(
    function* () {
      const [relayConfig, publishEnabled] = yield* Effect.all([
        readRelayConfig.pipe(Effect.orElseSucceed(() => null)),
        readPublishAgentActivityEnabled.pipe(Effect.orElseSucceed(() => false)),
      ]);
      const startupState = resolveAgentActivityPublishingStartupState({
        relayConfigured: relayConfig !== null,
        publishEnabled,
      });
      switch (startupState) {
        case "waiting-for-link":
          yield* Effect.logInfo(
            "agent activity publishing standby; waiting for T3 Connect link reconciliation",
          );
          break;
        case "disabled":
          yield* Effect.logInfo("agent activity publishing disabled by T3 Connect configuration");
          break;
        case "enabled":
          yield* Effect.logInfo("agent activity publishing enabled", {
            relayUrl: relayConfig?.url,
          });
          break;
      }
      yield* forkParked(
        Effect.sleep("1 second").pipe(
          Effect.andThen(publishActiveThreadsWhenConfigured(startupState !== "enabled")),
        ),
      );
      yield* forkParked(
        Effect.forever(
          Effect.sleep(RELAY_AGENT_ACTIVITY_HEARTBEAT_INTERVAL_MS).pipe(
            Effect.andThen(
              Effect.gen(function* () {
                // Marked before any enqueue yields, so a thread that finishes meanwhile stays gone.
                const threadIds = [...heartbeatDueByWorkingThread.keys()];
                for (const threadId of threadIds) heartbeatDueByWorkingThread.set(threadId, true);
                const publishedStates = yield* Ref.get(publishedStateByThreadRef);
                const activeRemoteThreads: Array<ThreadId> = [];
                for (const [threadId, identity] of publishedStates) {
                  if (isRemotePublishIdentity(identity)) {
                    activeRemoteThreads.push(threadId);
                  }
                }
                yield* Effect.forEach(
                  new Set([...threadIds, ...publishedWaitsByThread.keys(), ...activeRemoteThreads]),
                  enqueueThreadPublish,
                  {
                    discard: true,
                  },
                );
              }),
            ),
            Effect.catchCause((cause) =>
              Effect.logWarning("agent activity heartbeat sweep failed", {
                cause: Cause.pretty(cause),
              }),
            ),
          ),
        ),
      );
      const isForegroundItem = makeForegroundWorkTracker();
      yield* forkParked(
        Stream.runForEach(threads.streamReactorEvents("withTurnItems"), (event) => {
          const threadId = eventThreadId(event);
          if (
            event.type === "turn-item.updated" &&
            event.payload.type === "user_message" &&
            event.payload.createdBy === "user"
          ) {
            const atMs = DateTime.toEpochMillis(event.payload.startedAt ?? event.occurredAt);
            if (lastUserMessage === null || atMs >= lastUserMessage.atMs) {
              lastUserMessage = { atMs, fromPhone: event.payload.creationSource === "mobile" };
            }
          }
          const mayReadHeld =
            (event.type === "thread.visit-recorded" || event.type === "thread.visited") &&
            heldCompletions.get(threadId)?.holdUntilMs !== undefined;
          if (!mayReadHeld && !shouldPublishAgentAwarenessEvent(event, isForegroundItem(event))) {
            return Effect.void;
          }
          return Effect.logDebug("agent activity publishing queued thread publish", {
            eventType: event.type,
            threadId,
          }).pipe(Effect.andThen(enqueueThreadPublish(threadId)));
        }),
      );
    },
  );

  return AgentAwarenessRelay.of({
    publishThread,
    drain: catchUpIdle.await.pipe(Effect.andThen(worker.drain)),
    requestCatchUp: Effect.fn("AgentAwarenessRelay.requestCatchUp")(function () {
      return Queue.offer(catchUpRequests, undefined).pipe(Effect.asVoid);
    }),
    forgetLink,
    start,
  });
});

/** @public */
export const make = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const background = yield* BackgroundPolicy.BackgroundPolicy;
  const settings = yield* ServerSettings.ServerSettingsService;
  return yield* makeWithSource({
    threads,
    projects,
    clientLeases: Effect.map(background.snapshot, (snapshot) => snapshot.leases),
    holdPhoneAlerts: settings.getSettings.pipe(
      Effect.map((current) => current.holdPhoneAlertsAtComputer),
      Effect.orElseSucceed(() => true),
    ),
  });
});

export const layer = Layer.effect(AgentAwarenessRelay, make);
