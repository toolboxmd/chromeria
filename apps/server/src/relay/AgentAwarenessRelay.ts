import {
  rollsUpToParentAwareness,
  type AgentAwarenessThread,
  type LocalPendingWaitAwareness,
} from "../orchestration-v2/ProjectionStore.ts";
import {
  isListedThreadLineage,
  isProviderNativeSubagentThread,
  isStrictIsoDateTime,
  type EnvironmentId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
  type Project,
  type ThreadId,
} from "@t3tools/contracts";
import {
  RelayApi,
  RelayAgentActivityPublishRateLimitedError,
  RelayAuthInvalidError,
  type RelayAgentActivityPublishProofPayload,
  type RelayAgentActivityState,
} from "@t3tools/contracts/relay";
import {
  type SubagentRequestAwareness,
  isExpiredAgentActivityState,
  projectThreadAwarenessV2,
  subagentUserWait,
  turnItemCanChangeUserWait,
} from "@t3tools/shared/agentAwareness";
import { turnItemUpdateCanEndBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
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
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpApiClient from "effect/http-api/HttpApiClient";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import {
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
import { forkParked, forkParkedFiber } from "../serverActivation.ts";

export class AgentAwarenessRelay extends Context.Service<
  AgentAwarenessRelay,
  {
    readonly publishThread: (threadId: ThreadId) => Effect.Effect<void>;
    readonly drain: Effect.Effect<void>;
    readonly requestCatchUp: () => Effect.Effect<void>;
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/relay/AgentAwarenessRelay") {}

function eventThreadId(event: OrchestrationV2DomainEvent): ThreadId {
  return event.threadId;
}

function isTurnItemPayload(
  payload: unknown,
): payload is Pick<OrchestrationV2TurnItem, "type" | "status"> {
  return (
    typeof payload === "object" && payload !== null && "type" in payload && "status" in payload
  );
}

function shouldPublishAgentAwarenessEvent(
  event: Pick<OrchestrationV2DomainEvent, "type"> & { readonly payload?: unknown },
): boolean {
  if (
    event.type === "thread.created" &&
    typeof event.payload === "object" &&
    event.payload !== null &&
    "historyOrigin" in event.payload &&
    event.payload.historyOrigin === "v1_import"
  ) {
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
    case "turn-item.updated":
      return (
        isTurnItemPayload(event.payload) &&
        (turnItemUpdateCanEndBackgroundWork(event.payload) ||
          turnItemCanChangeUserWait(event.payload))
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
  subagentRequest: SubagentRequestAwareness | null = null,
): string {
  if (state === null) {
    return "null";
  }
  const { updatedAt: _updatedAt, ...meaningfulState } = state;
  // A child's next request reads the same as its last one, but it is a new
  // wait and must reach the phone.
  return JSON.stringify(
    subagentRequest === null ? meaningfulState : [meaningfulState, subagentRequest.requestId],
  );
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

// The same wait reads the same apart from the project title, which a rename changes.
function waitIdentity(
  state: RelayAgentActivityState,
  subagentRequest: SubagentRequestAwareness | null,
): string {
  return agentAwarenessPublishIdentity({ ...state, projectTitle: "" }, subagentRequest);
}

const RELAY_AGENT_ACTIVITY_DETAIL_MAX_LENGTH = 160;
const REDACTED_RELAY_AGENT_FAILURE_DETAIL = "The agent run failed.";
const RELAY_AGENT_ACTIVITY_RETRY_DELAYS_MS = [1_000, 2_000, 4_000, 8_000, 16_000] as const;
const isRelayAuthInvalidError = Schema.is(RelayAuthInvalidError);
const isRelayPublishRateLimitedError = Schema.is(RelayAgentActivityPublishRateLimitedError);
// Nothing else re-queues a thread when the network returns, so a lost terminal state is retried until it lands.
const RELAY_AGENT_ACTIVITY_STEADY_RETRY_DELAY_MS = 60_000;
const STARTUP_CATCH_UP_TIMEOUT_MS = 30_000;
const STARTUP_CATCH_UP_MAX_HOLD_MS = 120_000;
const DEGRADED_ACTIVE_SNAPSHOT_TIMEOUT_MS = 5_000;
const CATCH_UP_RETRY_INITIAL_DELAY_MS = 5_000;
const CATCH_UP_RETRY_MAX_DELAY_MS = 60_000;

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

interface SubagentRequest {
  readonly topLevelThreadId: ThreadId;
  readonly requestId: string;
}

interface SubagentAlert {
  readonly requestId: string;
  readonly updatedAt: string;
}

const waitingUser = (thread: AgentAwarenessThread | null) =>
  thread !== null && thread.archivedAt === null ? subagentUserWait(thread) : null;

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
  if (waitingUser(thread) !== null) return true;
  const subagent =
    thread.lineage.relationshipToParent === "subagent" && !isProviderNativeSubagentThread(thread);
  if (!subagent || thread.activityRunStatus == null) return false;
  return localRuntimeWaitsOf(thread).some(
    (wait) =>
      wait.kind !== "auth_refresh" && (wait.kind !== "user_input" || wait.userOnly === true),
  );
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
  if (subagent && thread.activityRunStatus != null) {
    for (const wait of localRuntimeWaitsOf(thread)) {
      if (wait.kind === "auth_refresh") continue;
      if (wait.kind === "user_input" && wait.userOnly !== true) continue;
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
  readonly pendingSubagentRequest: SubagentRequestAwareness | null;
}): {
  readonly projectId: string | null;
  readonly state: RelayAgentActivityState | null;
  /** The child request behind the state's wait, when the parent isn't waiting itself. */
  readonly subagentWait: SubagentRequestAwareness | null;
  readonly reason: "snapshot" | "thread-not-found" | "project-not-found";
} {
  if (Option.isNone(input.thread)) {
    return {
      projectId: null,
      state: null,
      subagentWait: null,
      reason: "thread-not-found",
    };
  }
  if (Option.isNone(input.project)) {
    return {
      projectId: input.thread.value.projectId,
      state: null,
      subagentWait: null,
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
  return {
    projectId: input.thread.value.projectId,
    state: snoozedCompletion(input.thread.value, state)
      ? null
      : sanitizeRelayAgentActivityState(state),
    subagentWait: childDrivesWait ? input.pendingSubagentRequest : null,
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
      // Publishing a waiting subagent republishes its top-level thread.
      if (subagentUserWait(thread) !== null) return true;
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

/** @public */
export const make = Effect.gen(function* () {
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const random = yield* SecureRandom.SecureRandom;
  const signingKey = yield* EnvironmentSigningKey;
  const scope = yield* Effect.scope;
  const startedAt = (yield* DateTime.now).epochMilliseconds;
  const catchUpRequests = yield* Queue.dropping<void>(1);
  const publishedStateByThreadRef = yield* Ref.make(new Map<ThreadId, string>());
  // Threads last published as starting or running, the only ones the heartbeat renews. True once
  // the sweep owes one a re-publish, and until that publish succeeds, so a failed one is retried.
  const heartbeatDueByWorkingThread = new Map<ThreadId, boolean>();
  // A project rename emits no thread event, so the sweep re-reads waiting threads. The thread's time
  // can move without a new wait, so a rename keeps the published time and Android does not re-alert.
  const publishedWaitByThread = new Map<
    ThreadId,
    { readonly identity: string; readonly updatedAt: string }
  >();
  // Android keys alerts by phase and time, so a child's unchanged request keeps
  // its first alert time through parent renames, relinks and the parent's own requests.
  const childAlertByThread = new Map<ThreadId, SubagentAlert>();
  const subagentRequests = new Map<ThreadId, SubagentRequest>();
  // Separate remote-wait layer discovery caches; never alters main's local shadow maps.
  const remoteChildParents = new Map<ThreadId, ThreadId>();
  const durableLocalChildParents = new Map<ThreadId, ThreadId>();
  let allRemoteChildrenSeeded = false;
  const seededRemoteRootThreadIds = new Set<ThreadId>();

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
    }).pipe(Effect.provide(FetchHttpClient.layer));

  let cachedRelayClient: Effect.Success<ReturnType<typeof makeRelayClient>> | undefined;
  let publishedRelayConfig: NonNullable<Effect.Success<typeof readRelayConfig>> | undefined;

  // Confirm through the same worker so tombstones cannot race live updates; recovery clears the deadline.
  const publishConfirmDeadlines = new Map<ThreadId, number>();
  // Threads whose confirmation holds a completion, so a thread that settles during the hold still alerts.
  const heldCompletions = new Set<ThreadId>();
  let schedulePublishConfirm: (threadId: ThreadId) => Effect.Effect<void> = () => Effect.void;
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
  // Hold event-driven publications until the first catch-up succeeds; after the max hold, fall
  // back to degraded main-only mode (remote layer off) until a catch-up succeeds.
  type StartupCatchUpGate = "holding" | "degraded" | "ready";
  let startupGate: StartupCatchUpGate = "ready";
  let startupDirtyGeneration = 0;
  const startupDirtyThreads = new Map<ThreadId, number>();
  let startupHoldFiber: Fiber.Fiber<void> | undefined;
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
    publishedWaitByThread.clear();
    if (options?.clearSeedCache === true) {
      allRemoteChildrenSeeded = false;
      seededRemoteRootThreadIds.clear();
    }
    yield* Ref.set(publishedStateByThreadRef, new Map());
  });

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
        .pipe(Effect.timeout("10 seconds"));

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
      if (!trackedChildInputs) {
        trackedChildInputs = true;
        const ownerMemo = new Map<ThreadId, ThreadId | null>();
        yield* trackSubagentRequest(threadId, threadShell, ownerMemo);
        if (startupGate === "ready") {
          yield* trackRemoteChildWaits(threadId, threadShell, ownerMemo);
        }
        if (
          ((trackedRemoteChildParent !== undefined && threadShell === null) ||
            (threadShell !== null && !isListedThreadLineage(threadShell.lineage))) &&
          !hasLivePublishedState(yield* Ref.get(publishedStateByThreadRef), threadId)
        ) {
          // Subagents and side chats have no relay rows to clear; per-event tombstones would needlessly redeliver user aggregates.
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
      const mainSnapshot = resolveAgentAwarenessRelayPublishSnapshot({
        environmentId,
        thread,
        project,
        pendingSubagentRequest: yield* currentSubagentRequestFor(threadId),
      });
      const mainPublishIdentity = agentAwarenessPublishIdentity(
        mainSnapshot.state,
        mainSnapshot.subagentWait,
      );
      const mainChildRequestId = mainSnapshot.subagentWait?.requestId;
      const childAlert = childAlertByThread.get(threadId);
      const publishedWait = publishedWaitByThread.get(threadId);
      const mainProjectedState =
        mainSnapshot.state !== null &&
        mainChildRequestId !== undefined &&
        childAlert?.requestId === mainChildRequestId
          ? { ...mainSnapshot.state, updatedAt: childAlert.updatedAt }
          : mainSnapshot.state !== null &&
              publishedWait !== undefined &&
              publishedWait.identity === waitIdentity(mainSnapshot.state, mainSnapshot.subagentWait)
            ? { ...mainSnapshot.state, updatedAt: publishedWait.updatedAt }
            : mainSnapshot.state;

      const updateMainShadow = () => {
        if (mainProjectedState !== null && mainChildRequestId !== undefined) {
          childAlertByThread.set(threadId, {
            requestId: mainChildRequestId,
            updatedAt: mainProjectedState.updatedAt,
          });
        }
        if (mainProjectedState !== null && isWaitingPhase(mainProjectedState.phase)) {
          publishedWaitByThread.set(threadId, {
            identity: waitIdentity(mainProjectedState, mainSnapshot.subagentWait),
            updatedAt: mainProjectedState.updatedAt,
          });
        } else {
          publishedWaitByThread.delete(threadId);
        }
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
      if (startupGate === "ready" && Option.isSome(thread) && Option.isSome(project)) {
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
      const evalNow = yield* DateTime.now;
      const nowMs = evalNow.epochMilliseconds;

      let remoteLayer: {
        readonly state: RelayAgentActivityState;
        readonly publishIdentity: string;
      } | null = null;
      if (startupGate === "ready" && Option.isSome(thread) && Option.isSome(project)) {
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
      const effectiveProjectedState = remoteLayer !== null ? remoteLayer.state : mainProjectedState;
      const effectivePublishIdentity =
        remoteLayer !== null ? remoteLayer.publishIdentity : mainPublishIdentity;

      if (
        (effectiveProjectedState?.phase === "completed" ||
          effectiveProjectedState?.phase === "failed") &&
        !hasLivePublishedState(publishedStateByThread, threadId)
      ) {
        if (Option.isNone(thread) || !terminalWorkSinceStart(thread.value, startedAt)) return;
      }
      const heartbeatDue =
        !remoteLayerActive &&
        heartbeatDueByWorkingThread.get(threadId) === true &&
        isHeartbeatPhase(effectiveProjectedState?.phase) &&
        publishedStateByThread.get(threadId) === effectivePublishIdentity;
      if (
        publishedStateByThread.get(threadId) === effectivePublishIdentity &&
        !heartbeatDue &&
        // A held completion settled after an earlier clear still has to alert.
        !(effectiveProjectedState === null && heldCompletions.has(threadId))
      ) {
        // Keep main's shadow state updated on every event even while the remote layer publishes.
        if (remoteLayerActive) {
          updateMainShadow();
        }
        // Clear moot deadlines so later transient nulls cannot skip their deferral window.
        publishConfirmDeadlines.delete(threadId);
        heldCompletions.delete(threadId);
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
      const requiresConfirmation =
        effectiveProjectedState === null || effectiveProjectedState.phase === "completed";
      if (requiresConfirmation) {
        if (effectiveProjectedState?.phase === "completed") heldCompletions.add(threadId);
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
        // Settled during the hold, not resumed: alert the current completion, then clear the card
        // on a new window. Only settlement may hide it; queued or silent runs also project to null.
        const unsettled =
          effectiveProjectedState === null &&
          heldCompletions.has(threadId) &&
          Option.isSome(thread) &&
          thread.value.settledOverride === "settled"
            ? resolveAgentAwarenessRelayPublishSnapshot({
                environmentId,
                thread: Option.some({ ...thread.value, settledOverride: null }),
                project,
                pendingSubagentRequest: null,
              })
            : null;
        if (unsettled?.state?.phase === "completed") {
          const completion = unsettled.state;
          yield* publishState({
            projectId: unsettled.projectId,
            state: completion,
            reason: unsettled.reason,
          }).pipe(withRelayClientTracing);
          heldCompletions.delete(threadId);
          publishedWaitByThread.delete(threadId);
          publishConfirmDeadlines.set(threadId, nowMs + 5_000);
          yield* Ref.update(publishedStateByThreadRef, (publishedStates) =>
            new Map(publishedStates).set(threadId, agentAwarenessPublishIdentity(completion)),
          );
          yield* schedulePublishConfirm(threadId);
          return;
        }
      } else {
        publishConfirmDeadlines.delete(threadId);
        heldCompletions.delete(threadId);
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
      yield* publishState({
        projectId: effectiveProjectId,
        state,
        reason: effectiveReason,
        proof,
      }).pipe(withRelayClientTracing);
      publishConfirmDeadlines.delete(threadId);
      heldCompletions.delete(threadId);
      if (remoteLayerActive) {
        heartbeatDueByWorkingThread.delete(threadId);
        updateMainShadow();
      } else {
        if (state !== null && mainChildRequestId !== undefined) {
          childAlertByThread.set(threadId, {
            requestId: mainChildRequestId,
            updatedAt: state.updatedAt,
          });
        }
        if (isHeartbeatPhase(state?.phase)) {
          heartbeatDueByWorkingThread.set(threadId, false);
        } else {
          heartbeatDueByWorkingThread.delete(threadId);
        }
        if (state !== null && isWaitingPhase(state.phase)) {
          publishedWaitByThread.set(threadId, {
            identity: waitIdentity(state, mainSnapshot.subagentWait),
            updatedAt: state.updatedAt,
          });
        } else {
          publishedWaitByThread.delete(threadId);
        }
      }
      yield* Ref.update(publishedStateByThreadRef, (publishedStates) =>
        new Map(publishedStates).set(threadId, effectivePublishIdentity),
      );
      return;
    }
  });

  const readAwarenessThread = (threadId: ThreadId) =>
    threads
      .getAgentAwarenessSnapshot(threadId)
      .pipe(Effect.map((snapshot) => snapshot.threads[0] ?? null));

  // The subagent helpers below are untraced: they run per event inside
  // publishThreadUnsafe, whose span already covers them.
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
    knownById?: ReadonlyMap<ThreadId, AgentAwarenessThread>,
    onOwnerAffected: (ownerId: ThreadId) => Effect.Effect<void> = enqueueTopLevelPublish,
  ) {
    const requestId = waitingUser(threadShell)?.id;
    const previous = subagentRequests.get(threadId);
    const hasDurableLocalWait = hasAnyLocalChildWait(threadShell);
    const previousDurableParent = durableLocalChildParents.get(threadId);
    // An unchanged wait still republishes its parent: a relink catch-up reaches it only here.
    if (threadShell === null || requestId === undefined) {
      if (hasDurableLocalWait && threadShell !== null) {
        const topLevelThreadId = yield* resolveChildOwnerThreadId(
          threadShell,
          knownById,
          ownerMemo,
        );
        if (topLevelThreadId !== null) {
          durableLocalChildParents.set(threadId, topLevelThreadId);
          if (previous !== undefined) {
            subagentRequests.delete(threadId);
          }
          if (previousDurableParent !== undefined && previousDurableParent !== topLevelThreadId) {
            yield* onOwnerAffected(previousDurableParent);
          }
          yield* onOwnerAffected(topLevelThreadId);
          return;
        }
      }
      durableLocalChildParents.delete(threadId);
      if (previous !== undefined) {
        subagentRequests.delete(threadId);
        yield* onOwnerAffected(previous.topLevelThreadId);
        return;
      }
      if (previousDurableParent !== undefined) {
        yield* onOwnerAffected(previousDurableParent);
      }
      return;
    }
    const topLevelThreadId =
      previous?.topLevelThreadId ??
      (yield* findTopLevelThreadId(threadShell, knownById).pipe(
        Effect.tapCause((cause) => {
          if (Cause.hasInterruptsOnly(cause) || !hasDurableLocalWait) {
            return Effect.void;
          }
          return resolveChildOwnerThreadId(threadShell, knownById, ownerMemo).pipe(
            Effect.flatMap((fallbackOwner) => {
              if (fallbackOwner === null) return Effect.void;
              durableLocalChildParents.set(threadId, fallbackOwner);
              return onOwnerAffected(fallbackOwner);
            }),
          );
        }),
      ));
    ownerMemo?.set(threadId, topLevelThreadId);
    if (topLevelThreadId === null) return;
    subagentRequests.set(threadId, { topLevelThreadId, requestId });
    durableLocalChildParents.set(threadId, topLevelThreadId);
    yield* onOwnerAffected(topLevelThreadId);
  });

  // The map can miss a child's update while publishing is off or the relay is
  // unlinked, so each waiting child is re-read before its parent is published.
  const currentSubagentRequestFor = Effect.fnUntraced(function* (topLevelThreadId: ThreadId) {
    let pending: SubagentRequestAwareness | null = null;
    for (const [childId, entry] of subagentRequests) {
      if (entry.topLevelThreadId !== topLevelThreadId) continue;
      const child = yield* readAwarenessThread(childId);
      const wait = waitingUser(child);
      if (child === null || wait === null) {
        subagentRequests.delete(childId);
        continue;
      }
      if (wait.id !== entry.requestId)
        subagentRequests.set(childId, { ...entry, requestId: wait.id });
      // The newest wait is the one to announce.
      if (pending === null || DateTime.isGreaterThan(child.updatedAt, pending.updatedAt)) {
        pending = {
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
    knownById?: ReadonlyMap<ThreadId, AgentAwarenessThread>,
    onOwnerAffected: (ownerId: ThreadId) => Effect.Effect<void> = enqueueTopLevelPublish,
  ) {
    const nowMs = (yield* DateTime.now).epochMilliseconds;
    const waits = remoteChildWaits(threadShell, nowMs);
    const previousTopLevelThreadId = remoteChildParents.get(threadId);
    // An unchanged wait still republishes its parent: a relink catch-up reaches it only here.
    if (threadShell === null || waits.length === 0) {
      if (previousTopLevelThreadId === undefined) return;
      remoteChildParents.delete(threadId);
      yield* onOwnerAffected(previousTopLevelThreadId);
      return;
    }
    const topLevelThreadId = yield* resolveChildOwnerThreadId(threadShell, knownById, ownerMemo);
    if (topLevelThreadId === null) {
      if (previousTopLevelThreadId !== undefined) {
        remoteChildParents.delete(threadId);
        yield* onOwnerAffected(previousTopLevelThreadId);
      }
      return;
    }
    remoteChildParents.set(threadId, topLevelThreadId);
    if (previousTopLevelThreadId !== undefined && previousTopLevelThreadId !== topLevelThreadId) {
      yield* onOwnerAffected(previousTopLevelThreadId);
    }
    yield* onOwnerAffected(topLevelThreadId);
  });

  const processThreadPublish = Effect.fnUntraced(function* (threadId: ThreadId) {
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
        if (Cause.hasInterruptsOnly(cause)) return Effect.void;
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

  type PreparedCatchUp =
    | { readonly status: "unlinked" | "disabled" | "failed" }
    | {
        readonly status: "ready";
        readonly threadIdsToPublish: ReadonlyArray<ThreadId>;
        readonly deferredLocalChildren: ReadonlyMap<ThreadId, AgentAwarenessThread | null>;
        readonly knownById: ReadonlyMap<ThreadId, AgentAwarenessThread>;
      };

  const prepareActiveThreadsCatchUp = Effect.gen(function* (): Effect.fn.Return<
    PreparedCatchUp,
    | Effect.Error<ReturnType<typeof threads.getAgentAwarenessSnapshot>>
    | Effect.Error<typeof projects.snapshot>
  > {
    const relayUrl = yield* readSecretString(RELAY_URL_SECRET).pipe(
      Effect.orElseSucceed(() => null),
    );
    if (!relayUrl) {
      yield* Effect.logDebug("agent activity snapshot skipped; relay link credentials unavailable");
      return { status: "unlinked" as const };
    }
    const publishAgentActivity = yield* readPublishAgentActivityEnabled.pipe(
      Effect.orElseSucceed(() => false),
    );
    if (!publishAgentActivity) {
      yield* Effect.logDebug("agent activity snapshot skipped; publication disabled");
      return { status: "disabled" as const };
    }
    const relayConfig = yield* readRelayConfig.pipe(Effect.orElseSucceed(() => null));
    if (!relayConfig) {
      yield* Effect.logDebug("agent activity snapshot skipped; relay link credentials unavailable");
      return { status: "unlinked" as const };
    }
    const environmentId = yield* serverEnvironment.getEnvironmentId;
    const projectSnapshot = yield* projects.snapshot;
    // Snapshot without clearing so any timeout, error, or defect keeps every dirty thread.
    const seenDirtyGen = new Map<ThreadId, number>();
    const initialDirtyIds: Array<ThreadId> = [];
    if (startupGate === "holding") {
      for (const [dirtyId, gen] of startupDirtyThreads) {
        seenDirtyGen.set(dirtyId, gen);
        initialDirtyIds.push(dirtyId);
      }
    }
    const activitySnapshot = yield* threads.getAgentAwarenessSnapshot(undefined, {
      completedAfter: DateTime.formatIso(DateTime.makeUnsafe(startedAt)),
    });
    const duringSnapshotDirtyIds: Array<ThreadId> = [];
    if (startupGate === "holding") {
      for (const [dirtyId, gen] of startupDirtyThreads) {
        if (gen > (seenDirtyGen.get(dirtyId) ?? 0)) {
          seenDirtyGen.set(dirtyId, gen);
          duringSnapshotDirtyIds.push(dirtyId);
        }
      }
    }

    // Two-phase flush: ingest all catch-up results and dirty threads (local and remote children
    // included) into owner maps before publishing any listed thread from that complete state.
    yield* recordRemoteWaitingChildren(activitySnapshot.threads);
    allRemoteChildrenSeeded = true;
    const activeThreadIds = resolveAgentAwarenessRelayActiveThreadIds({
      environmentId,
      startedAt,
      nowMs: (yield* DateTime.now).epochMilliseconds,
      projects: projectSnapshot.projects,
      threads: activitySnapshot.threads,
    });
    const knownById = new Map<ThreadId, AgentAwarenessThread>();
    for (const thread of activitySnapshot.threads) {
      knownById.set(thread.id, thread);
    }
    const projectById = new Map(projectSnapshot.projects.map((project) => [project.id, project]));
    const isParentWaitingOnItsOwn = (thread: AgentAwarenessThread): boolean => {
      if (thread.archivedAt !== null) return false;
      const project = projectById.get(thread.projectId);
      if (!project) return false;
      const parentOnly = projectThreadAwarenessV2({
        environmentId,
        project,
        thread: { ...thread, remotePendingRequest: null },
      });
      return parentOnly !== null && isWaitingPhase(parentOnly.phase);
    };
    const publishedStateByThread = yield* Ref.get(publishedStateByThreadRef);
    const publishedTargets = new Set<ThreadId>();
    const seenWaitingListedOwners = new Set<ThreadId>();
    const deferredLocalChildren = new Map<ThreadId, AgentAwarenessThread | null>();
    const recordAffectedOwner = (ownerId: ThreadId) =>
      Effect.sync(() => {
        publishedTargets.add(ownerId);
      });
    const ingestChild = Effect.fnUntraced(function* (
      childId: ThreadId,
      childShell: AgentAwarenessThread | null,
    ) {
      const ownerMemo = new Map<ThreadId, ThreadId | null>();
      yield* trackRemoteChildWaits(childId, childShell, ownerMemo, knownById, recordAffectedOwner);
      if (childShell !== null && hasAnyLocalChildWait(childShell)) {
        const durableOwner = yield* resolveChildOwnerThreadId(childShell, knownById, ownerMemo);
        if (durableOwner !== null) {
          durableLocalChildParents.set(childId, durableOwner);
        }
      }
      const localOwner =
        childShell === null
          ? (subagentRequests.get(childId)?.topLevelThreadId ?? null)
          : yield* findTopLevelThreadId(childShell, knownById).pipe(
              Effect.catchCauseIf(
                (cause) => !Cause.hasInterruptsOnly(cause),
                () => Effect.succeed(null),
              ),
            );
      if (localOwner !== null && seenWaitingListedOwners.has(localOwner)) {
        deferredLocalChildren.set(childId, childShell);
      } else {
        deferredLocalChildren.delete(childId);
        yield* trackSubagentRequest(
          childId,
          childShell,
          ownerMemo,
          knownById,
          recordAffectedOwner,
        ).pipe(
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.logWarning("skipping child local wait rollup during catch-up ingest", {
                threadId: childId,
                cause: Cause.pretty(cause),
              }),
          ),
        );
      }
      if (hasLivePublishedState(publishedStateByThread, childId)) {
        publishedTargets.add(childId);
      }
    });

    const dirtyNeedingFreshRead = new Set<ThreadId>(duringSnapshotDirtyIds);
    for (const dirtyId of initialDirtyIds) {
      if (!knownById.has(dirtyId)) {
        dirtyNeedingFreshRead.add(dirtyId);
      }
    }
    for (const dirtyId of dirtyNeedingFreshRead) {
      const exit = yield* Effect.exit(readAwarenessThread(dirtyId));
      if (Exit.isFailure(exit)) {
        if (Cause.hasInterruptsOnly(exit.cause)) {
          return yield* Effect.failCause(exit.cause);
        }
        publishedTargets.add(dirtyId);
        continue;
      }
      if (exit.value !== null) {
        knownById.set(dirtyId, exit.value);
      } else {
        knownById.delete(dirtyId);
      }
    }

    const activeIdSet = new Set<ThreadId>(activeThreadIds);
    const orderedDirtyIds = [...new Set<ThreadId>([...initialDirtyIds, ...duringSnapshotDirtyIds])];
    const processedIds = new Set<ThreadId>();
    // Replay dirty threads in event arrival order first so pre-catch-up child events enter main's
    // tracking before their parent projects, while snapshot-order parent-first waits keep main's order.
    for (const dirtyId of orderedDirtyIds) {
      processedIds.add(dirtyId);
      const shell = knownById.get(dirtyId) ?? null;
      if (
        shell === null ||
        !isListedThreadLineage(shell.lineage) ||
        rollsUpToParentAwareness(shell.lineage)
      ) {
        yield* ingestChild(dirtyId, shell);
      } else {
        publishedTargets.add(dirtyId);
        if (isParentWaitingOnItsOwn(shell)) {
          seenWaitingListedOwners.add(dirtyId);
        }
      }
    }
    for (const thread of activitySnapshot.threads) {
      if (processedIds.has(thread.id)) continue;
      processedIds.add(thread.id);
      const latest = knownById.get(thread.id) ?? thread;
      if (!isListedThreadLineage(latest.lineage) || rollsUpToParentAwareness(latest.lineage)) {
        yield* ingestChild(latest.id, latest);
      } else if (activeIdSet.has(latest.id)) {
        publishedTargets.add(latest.id);
        if (isParentWaitingOnItsOwn(latest)) {
          seenWaitingListedOwners.add(latest.id);
        }
      }
    }
    for (;;) {
      if (startupGate !== "holding") break;
      const tailDirtyIds: Array<ThreadId> = [];
      for (const [dirtyId, gen] of startupDirtyThreads) {
        if (gen > (seenDirtyGen.get(dirtyId) ?? 0)) {
          seenDirtyGen.set(dirtyId, gen);
          tailDirtyIds.push(dirtyId);
        }
      }
      if (tailDirtyIds.length === 0) {
        break;
      }
      for (const tailId of tailDirtyIds) {
        const exit = yield* Effect.exit(readAwarenessThread(tailId));
        if (Exit.isFailure(exit)) {
          if (Cause.hasInterruptsOnly(exit.cause)) {
            return yield* Effect.failCause(exit.cause);
          }
          publishedTargets.add(tailId);
          continue;
        }
        const shell = exit.value;
        if (shell !== null) {
          knownById.set(tailId, shell);
        } else {
          knownById.delete(tailId);
        }
        if (
          shell === null ||
          !isListedThreadLineage(shell.lineage) ||
          rollsUpToParentAwareness(shell.lineage)
        ) {
          yield* ingestChild(tailId, shell);
        } else {
          publishedTargets.add(tailId);
          if (isParentWaitingOnItsOwn(shell)) {
            seenWaitingListedOwners.add(tailId);
          }
        }
      }
    }
    startupDirtyThreads.clear();
    startupGate = "ready";
    const holdFiber = startupHoldFiber;
    startupHoldFiber = undefined;
    if (holdFiber !== undefined) {
      yield* Fiber.interrupt(holdFiber);
    }

    return {
      status: "ready" as const,
      threadIdsToPublish: [...publishedTargets],
      deferredLocalChildren,
      knownById,
    };
  });

  const flushPreparedCatchUp = Effect.fnUntraced(function* (prepared: {
    readonly threadIdsToPublish: ReadonlyArray<ThreadId>;
    readonly deferredLocalChildren: ReadonlyMap<ThreadId, AgentAwarenessThread | null>;
    readonly knownById: ReadonlyMap<ThreadId, AgentAwarenessThread>;
  }) {
    if (prepared.threadIdsToPublish.length === 0 && prepared.deferredLocalChildren.size === 0) {
      yield* Effect.logDebug("agent activity snapshot has no publishable threads");
      return;
    }
    if (prepared.threadIdsToPublish.length > 0) {
      yield* Effect.logInfo("publishing active agent activity snapshot", {
        count: prepared.threadIdsToPublish.length,
      });
      yield* Effect.forEach(prepared.threadIdsToPublish, enqueueThreadPublish, { discard: true });
      yield* worker.drain;
    }
    if (prepared.deferredLocalChildren.size > 0) {
      for (const [childId, childShell] of prepared.deferredLocalChildren) {
        const ownerMemo = new Map<ThreadId, ThreadId | null>();
        yield* trackSubagentRequest(childId, childShell, ownerMemo, prepared.knownById).pipe(
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.logWarning("skipping deferred child local wait rollup after catch-up", {
                threadId: childId,
                cause: Cause.pretty(cause),
              }),
          ),
        );
      }
      yield* worker.drain;
    }
  });

  const enterDegradedStartupMode = Effect.fnUntraced(function* () {
    if (startupGate !== "holding") return;
    startupGate = "degraded";
    const dirtyThreadIds = [...startupDirtyThreads.keys()];
    startupDirtyThreads.clear();
    yield* Effect.logWarning(
      "agent activity startup catch-up did not succeed within max hold; lifting gate in degraded mode with remote layer off",
      {
        maxHoldMs: STARTUP_CATCH_UP_MAX_HOLD_MS,
        dirtyCount: dirtyThreadIds.length,
      },
    );
    const publishAgentActivity = yield* readPublishAgentActivityEnabled.pipe(
      Effect.orElseSucceed(() => false),
    );
    if (!publishAgentActivity) return;
    const relayConfig = yield* readRelayConfig.pipe(Effect.orElseSucceed(() => null));
    if (!relayConfig) return;
    const enqueued = new Set<ThreadId>();
    for (const dirtyId of dirtyThreadIds) {
      enqueued.add(dirtyId);
      yield* enqueueThreadPublish(dirtyId);
    }
    const activeSnapshotExit = yield* Effect.exit(
      Effect.gen(function* () {
        const environmentId = yield* serverEnvironment.getEnvironmentId;
        const projectSnapshot = yield* projects.snapshot;
        const activitySnapshot = yield* threads.getAgentAwarenessSnapshot(undefined, {
          completedAfter: DateTime.formatIso(DateTime.makeUnsafe(startedAt)),
        });
        return resolveAgentAwarenessRelayActiveThreadIds({
          environmentId,
          startedAt,
          nowMs: (yield* DateTime.now).epochMilliseconds,
          projects: projectSnapshot.projects,
          threads: activitySnapshot.threads,
        });
      }).pipe(Effect.timeoutOption(DEGRADED_ACTIVE_SNAPSHOT_TIMEOUT_MS)),
    );
    if (Exit.isFailure(activeSnapshotExit)) {
      if (Cause.hasInterruptsOnly(activeSnapshotExit.cause)) {
        return yield* Effect.failCause(activeSnapshotExit.cause);
      }
      return;
    }
    if (Option.isNone(activeSnapshotExit.value)) return;
    for (const activeId of activeSnapshotExit.value.value) {
      if (enqueued.has(activeId)) continue;
      enqueued.add(activeId);
      yield* enqueueThreadPublish(activeId);
    }
  });

  // Unlinked and failing catch-up sweeps back off from 5 s to 60 s. A linked disabled environment
  // keeps 5 s because `t3 connect publish` can turn publishing on from another process. Keep this
  // untraced: an unlinked environment can retry for the lifetime of the process.
  const publishActiveThreadsWhenConfigured = Effect.fnUntraced(function* (
    logEnabledWhenReady: boolean,
  ) {
    let unlinkedRetryDelayMs = CATCH_UP_RETRY_INITIAL_DELAY_MS;
    let failedRetryDelayMs = CATCH_UP_RETRY_INITIAL_DELAY_MS;
    while (true) {
      const prepared: PreparedCatchUp = yield* prepareActiveThreadsCatchUp.pipe(
        Effect.timeoutOption(STARTUP_CATCH_UP_TIMEOUT_MS),
        Effect.flatMap((timed): Effect.Effect<PreparedCatchUp> => {
          if (Option.isSome(timed)) {
            return Effect.succeed(timed.value);
          }
          return Effect.logWarning("agent activity catch-up timed out", {
            timeoutMs: STARTUP_CATCH_UP_TIMEOUT_MS,
          }).pipe(Effect.as({ status: "failed" as const }));
        }),
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          (cause): Effect.Effect<PreparedCatchUp> =>
            Effect.logWarning("agent activity catch-up failed", {
              cause: Cause.pretty(cause),
            }).pipe(Effect.as({ status: "failed" as const })),
        ),
      );
      if (prepared.status === "ready") {
        // Drain publish worker outside the 30s catch-up timeout so slow HTTP publishes never retry catch-up.
        yield* flushPreparedCatchUp(prepared).pipe(
          Effect.catchCauseIf(
            (cause) => !Cause.hasInterruptsOnly(cause),
            (cause) =>
              Effect.logWarning("agent activity catch-up flush failed", {
                cause: Cause.pretty(cause),
              }),
          ),
        );
        if (logEnabledWhenReady) {
          const relayConfig = yield* readRelayConfig.pipe(Effect.orElseSucceed(() => null));
          yield* Effect.logInfo("agent activity publishing enabled after link reconciliation", {
            relayUrl: relayConfig?.url,
          });
        }
        logEnabledWhenReady = false;
        unlinkedRetryDelayMs = CATCH_UP_RETRY_INITIAL_DELAY_MS;
        failedRetryDelayMs = CATCH_UP_RETRY_INITIAL_DELAY_MS;
        yield* Queue.take(catchUpRequests);
        continue;
      }
      const retryDelayMs =
        prepared.status === "unlinked"
          ? unlinkedRetryDelayMs
          : prepared.status === "failed"
            ? failedRetryDelayMs
            : CATCH_UP_RETRY_INITIAL_DELAY_MS;
      yield* Effect.race(Effect.sleep(retryDelayMs), Queue.take(catchUpRequests));
      if (prepared.status === "unlinked") {
        unlinkedRetryDelayMs = Math.min(unlinkedRetryDelayMs * 2, CATCH_UP_RETRY_MAX_DELAY_MS);
      } else if (prepared.status === "failed") {
        failedRetryDelayMs = Math.min(failedRetryDelayMs * 2, CATCH_UP_RETRY_MAX_DELAY_MS);
      }
    }
  });

  schedulePublishConfirm = (threadId) =>
    Effect.forkIn(
      Effect.sleep("5 seconds").pipe(
        Effect.andThen(worker.enqueue(threadId)),
        Effect.catchCause((cause) =>
          Effect.logWarning("deferred agent activity confirmation failed", {
            threadId,
            cause: Cause.pretty(cause),
          }),
        ),
      ),
      scope,
    ).pipe(Effect.asVoid);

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
      startupGate = "holding";
      startupDirtyThreads.clear();
      startupHoldFiber = yield* forkParkedFiber(
        Effect.sleep(STARTUP_CATCH_UP_MAX_HOLD_MS).pipe(
          Effect.andThen(enterDegradedStartupMode()),
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : Effect.logWarning("degraded startup catch-up fallback failed", {
                  cause: Cause.pretty(cause),
                }),
          ),
          Effect.asVoid,
        ),
      );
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
                if (startupGate === "holding") return;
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
                  new Set([...threadIds, ...publishedWaitByThread.keys(), ...activeRemoteThreads]),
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
      yield* forkParked(
        Stream.runForEach(threads.streamDomainEvents, (event) => {
          const threadId = eventThreadId(event);
          if (!shouldPublishAgentAwarenessEvent(event)) {
            return Effect.void;
          }
          if (startupGate === "holding") {
            startupDirtyThreads.set(threadId, ++startupDirtyGeneration);
            return Effect.logDebug(
              "agent activity publishing marked thread dirty until startup catch-up completes",
              {
                eventType: event.type,
                threadId,
              },
            );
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
    drain: worker.drain,
    requestCatchUp: Effect.fn("AgentAwarenessRelay.requestCatchUp")(function () {
      return Queue.offer(catchUpRequests, undefined).pipe(Effect.asVoid);
    }),
    start,
  });
});

export const layer = Layer.effect(AgentAwarenessRelay, make);
