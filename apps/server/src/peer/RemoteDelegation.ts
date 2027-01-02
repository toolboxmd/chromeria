import {
  CommandId,
  MessageId,
  NodeId,
  type EnvironmentId,
  type ProjectId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import { threadRequestNamespace } from "../mcp/requestIdentity.ts";
import { repositoryGroupingKeyOf } from "@t3tools/contracts/environment";
import {
  ORCHESTRATION_V2_BACKGROUND_WORK_RUNNING_CODE,
  type OrchestrationV2RemoteTaskChild,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import {
  MAX_DELEGATION_CLAIMS_RELEASED,
  OrchestratorMcpCapabilitiesInput,
  OrchestratorMcpCapabilitiesResult,
  OrchestratorMcpDelegationClaimsInput,
  OrchestratorMcpDelegationClaimsResult,
  OrchestratorMcpFailure,
  type OrchestratorMcpDelegationClaim,
  type OrchestratorMcpDelegateTaskInput,
  type OrchestratorMcpTaskCancelResult,
  type OrchestratorMcpThreadRun,
  type OrchestratorMcpThreadSendResult,
  type OrchestratorMcpThreadTimelineItem,
} from "@t3tools/contracts/orchestratorMcp";
import {
  admitDelegateRole,
  PRISM_DELEGATE_ROLE_ERROR,
  type PrismRunGroupRole,
} from "@t3tools/contracts/prism";
import { type ProviderInstanceId, ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { runGroupMember } from "../orchestration-v2/RunGroups.ts";
import * as Arr from "effect/Array";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Tool from "effect/ai/Tool";
import { withExecutedModelNote } from "@t3tools/provider-core/server/subagentProjection";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { isExactNoReplyMarker } from "@t3tools/shared/noReply";
import { projectsWithRepository } from "@t3tools/shared/repositoryProjects";
import { routineSpan } from "@t3tools/shared/observability";
import {
  toolAllowlistsEqual,
  toolPolicyModeRejection,
} from "@t3tools/provider-core/server/toolPolicy";
import * as ThreadMcpConfig from "../orchestration-v2/ThreadMcpConfig.ts";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { peerCapabilities } from "@t3tools/contracts/environment";
import {
  type PeerReturnPair,
  type PeerTaskObservation,
  type PeerTaskStop,
  type PeerTaskStopRefusal,
  type PeerTaskView,
  type PeerTaskResource,
  type PeerTaskLifecycleResult,
  PeerTaskSnapshot,
} from "@t3tools/contracts/peerTask";
import * as Prism from "../prism/PrismService.ts";
import * as PurposeAdmission from "../orchestration-v2/ExecutionPurpose.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { assertSameLink } from "../mcp/linkOrigin.ts";
import { assertTargetWithinLimits, unavailable } from "../mcp/threadAccess.ts";
import { type ProjectListRow, ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import {
  resolveInteractionMode,
  resolveRuntimeMode,
  taskPrompt,
  runtimeModeRank,
} from "../mcp/delegatedTaskModes.ts";
import { DispatchModeLimit } from "../orchestration-v2/DispatchModeLimit.ts";
import { refusedMessageNotice } from "../orchestration-v2/NotificationMailbox.ts";
import { hasReleasableDelegationClaim } from "../orchestration-v2/remoteDelegatedTask.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import { forkParked } from "../serverActivation.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as DelegatedWorktreeBase from "./DelegatedWorktreeBase.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as PeerLinks from "./PeerLinks.ts";
import * as PeerMcpClient from "./PeerMcpClient.ts";

/** How long one follow of a remote task waits on its thread there before checking again. */
const FOLLOW_WAIT_MS = 10 * 60 * 1_000;
const PENDING_WAIT_MS = 15 * 1_000;
/** How long a plain send is followed for a refused start, such as behind a long queue. */
const REFUSAL_WATCH_LIMIT = Duration.hours(24);
/** A turn still running after this long was not refused. */
const REFUSAL_WAIT_MS = 45_000;
/** A linked environment that stops answering is retried, backing off to this. */
const FOLLOW_MAX_BACKOFF = Duration.minutes(5);
/** A follower that hits this many defects in a row fails its task instead of retrying. */
const FOLLOW_MAX_DEFECTS = 3;
/** How long a cancel waits for the destination's answer; the attempt continues without it. */
const INLINE_STOP_WAIT = Duration.seconds(5);
/** How long a quiet settled remote task stays in the active shared watch before parking cold. */
const DEFAULT_QUIET_WATCH_MAX_IDLE_MS = 60 * 60 * 1_000;
/** Tests override this to verify cold-task retirement without waiting an hour. */
const QuietWatchMaxIdleMs = Context.Reference<number>(
  "t3/peer/RemoteDelegation/QuietWatchMaxIdleMs",
  { defaultValue: () => DEFAULT_QUIET_WATCH_MAX_IDLE_MS },
);
/** How a follower retries; tests step it by hand. */
export const FollowRetrySchedule = Context.Reference<Schedule.Schedule<unknown>>(
  "t3/peer/RemoteDelegation/FollowRetrySchedule",
  {
    defaultValue: () =>
      Schedule.exponential(Duration.seconds(2)).pipe(
        Schedule.modifyDelay(({ duration }) =>
          Effect.succeed(Duration.min(duration, FOLLOW_MAX_BACKOFF)),
        ),
      ),
  },
);

/** A task is recorded just after its launch, so a claim this new may still get its record. */
const CLAIM_MIN_AGE_MS = 60 * 60 * 1_000;
/** How the recovery of false claims retries what it could not finish; tests step it by hand. */
const ClaimRecoveryRetrySchedule = Context.Reference<Schedule.Schedule<unknown>>(
  "t3/peer/RemoteDelegation/ClaimRecoveryRetrySchedule",
  {
    defaultValue: () =>
      Schedule.exponential(Duration.minutes(5)).pipe(
        Schedule.modifyDelay(({ duration }) =>
          Effect.succeed(Duration.min(duration, Duration.hours(1))),
        ),
      ),
  },
);

type ThreadScope = McpInvocationContext.McpThreadInvocationScope;
const encodeSnapshot = Schema.encodeSync(Schema.fromJsonString(PeerTaskSnapshot));
const snapshotWithoutTime = (snapshot: PeerTaskSnapshot) =>
  encodeSnapshot({
    ...snapshot,
    observedAt: "1970-01-01T00:00:00.000Z",
    requests: snapshot.requests.map(({ firstObservedAt: _firstObservedAt, ...request }) => request),
  });

/** `orchestrator_capabilities` there. Its toolkit imports this module, so it is described here. */
const RemoteCapabilitiesTool = Tool.make("orchestrator_capabilities", {
  parameters: OrchestratorMcpCapabilitiesInput,
  success: OrchestratorMcpCapabilitiesResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
}).annotate(Tool.Readonly, true);

/** `t3_thread_delegation_claims` there, described here for the same reason. */
const RemoteDelegationClaimsTool = Tool.make("t3_thread_delegation_claims", {
  parameters: OrchestratorMcpDelegationClaimsInput,
  success: OrchestratorMcpDelegationClaimsResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
});

/**
 * `delegate_task` to a linked environment. The task's child is an ordinary
 * thread there, launched through the link; the parent here records the task
 * like a local one, without a child thread. Durable observation preserves the
 * first result and delivers later real results through the existing parent wake owner.
 */
export class RemoteDelegation extends Context.Service<
  RemoteDelegation,
  {
    readonly requestStop: (
      parentThreadId: ThreadId,
      taskId: NodeId,
      requestId: string,
      reason?: string,
    ) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;
    readonly view: (
      parentThreadId: ThreadId,
      taskId: NodeId,
      after: number,
      textOffset?: number,
      resource?: PeerTaskResource,
    ) => Effect.Effect<PeerTaskView, OrchestratorMcpFailure>;
    readonly delegate: (
      scope: ThreadScope,
      input: OrchestratorMcpDelegateTaskInput & {
        readonly target: NonNullable<OrchestratorMcpDelegateTaskInput["target"]> & {
          readonly environmentId: EnvironmentId;
        };
      },
    ) => Effect.Effect<{ readonly taskId: NodeId }, OrchestratorMcpFailure>;
    /**
     * `delegate_task` of a Run group to a linked environment: its Colors come from
     * there, and every member is recorded here in one command, followed before any wait.
     */
    readonly delegateGroup: (
      scope: ThreadScope,
      input: OrchestratorMcpDelegateTaskInput & {
        readonly target: NonNullable<OrchestratorMcpDelegateTaskInput["target"]> & {
          readonly environmentId: EnvironmentId;
        };
      },
      group: {
        readonly commandId: CommandId;
        readonly groupId: NodeId;
        readonly key: string;
        readonly role: PrismRunGroupRole;
        readonly run: number;
      },
    ) => Effect.Effect<ReadonlyArray<NodeId>, OrchestratorMcpFailure>;
    /** Follows tasks already recorded, as a replayed group request finds them. */
    readonly ensureFollowing: (
      parentThreadId: ThreadId,
      taskIds: ReadonlyArray<NodeId>,
    ) => Effect.Effect<void>;
    /** Whether a request with this key was already accepted as one remote task. */
    readonly acceptedAsTask: (scope: ThreadScope, key: string) => Effect.Effect<boolean>;
    /**
     * Records a durable Stop obligation. Receipts distinguish a pending request,
     * destination acknowledgement and settled execution; the first result stays intact.
     */
    readonly cancel: (
      scope: ThreadScope,
      task: OrchestrationV2Subagent,
      input: {
        readonly reason?: string | undefined;
        readonly clientRequestId?: string | undefined;
      },
    ) => Effect.Effect<OrchestratorMcpTaskCancelResult, OrchestratorMcpFailure>;
    /**
     * The status of the task's run there, or null when it cannot be read: an
     * unreachable machine reads as no news rather than failing the read here.
     */
    readonly runStatus: (
      scope: ThreadScope,
      task: OrchestrationV2Subagent,
    ) => Effect.Effect<Pick<OrchestratorMcpThreadRun, "status" | "statusDetail"> | null>;
    /**
     * Tells the calling thread if `sent`, a send over the link that started or queued a run on a
     * thread that is none of its tasks, is refused there as the turn starts.
     */
    readonly watchRefusal: (
      scope: McpInvocationContext.McpInvocationScope,
      environmentId: EnvironmentId,
      message: string,
      sent: OrchestratorMcpThreadSendResult,
    ) => Effect.Effect<void>;
    /**
     * Lists the threads here that claim a parent in `parentEnvironmentId` and that `scope` may
     * change, or releases those of them `release` names.
     */
    readonly delegationClaims: (
      scope: McpInvocationContext.McpInvocationScope,
      input: OrchestratorMcpDelegationClaimsInput,
    ) => Effect.Effect<OrchestratorMcpDelegationClaimsResult, OrchestratorMcpFailure>;
    /**
     * Restores lifecycle observation and outstanding Stop obligations after a restart. Also
     * releases, once per environment, threads that claim a parent here which has no task for them.
     */
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    /** Wakes a cold quiet task when touched (e.g., `task_status` or `view`). */
    readonly wakeTask?: (parentThreadId: ThreadId, taskId: NodeId) => Effect.Effect<void>;
    /** Wakes any cold or quiet task watching this remote child thread (e.g., `t3_thread_send`). */
    readonly wakeRemoteChild?: (
      environmentId: EnvironmentId,
      childThreadId: ThreadId,
    ) => Effect.Effect<void>;
  }
>()("t3/peer/RemoteDelegation") {}

/**
 * Refusals that following again cannot change: the link was revoked, expired
 * or forgotten, or the thread or run there is gone. Anything else (the other
 * machine asleep, a dropped route) is worth retrying.
 */
/** The other side refused because the thread there runs above this caller's modes. */
const isModeRefusal = (error: OrchestratorMcpFailure) =>
  error.code === "runtime_mode_escalation_denied" ||
  error.code === "interaction_mode_escalation_denied";

const isFinal = (error: OrchestratorMcpFailure) =>
  error.code === "capability_denied" ||
  error.code === "thread_not_found" ||
  error.code === "run_not_found";

const make = Effect.gen(function* () {
  const followRetry = yield* FollowRetrySchedule;
  const quietWatchMaxIdleMs = yield* QuietWatchMaxIdleMs;
  const configs = yield* Effect.serviceOption(ThreadMcpConfig.ThreadMcpConfig);
  const claimRecoveryRetry = yield* ClaimRecoveryRetrySchedule;
  const forwarding = yield* PeerForwarding.PeerForwarding;
  const peers = yield* PeerMcpClient.PeerMcpClient;
  const requireLifecycle = (environmentId: EnvironmentId, generation?: string) =>
    peers.requireTaskLifecycle === undefined
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Delegated lifecycle v1 is unsupported by this transport.",
          }),
        )
      : peers.requireTaskLifecycle(environmentId, generation);

  const links = yield* PeerLinks.PeerLinks;
  const sql = yield* SqlClient.SqlClient;
  // Left to choose, SQLite walks every thread's events by sequence, which can outlive a peer's Stop.
  const threadEvents = sql`orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence WHERE application_event_version=2 AND aggregate_kind='thread'`;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectService.ProjectService;
  const repositoryIdentities = yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
  const random = yield* SecureRandom.SecureRandom;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const hereId = yield* ServerEnvironment.ServerEnvironment.pipe(
    Effect.flatMap((environment) => environment.getEnvironmentId),
  );
  // Followers live as long as this service, so shutting down stops them.
  const followers = yield* Scope.Scope;
  const resultLocks = yield* KeyedLock.make<string>();

  const readTaskRecords = (parentThreadId: ThreadId, taskId: NodeId) =>
    threads.getThreadRecords(parentThreadId, ["subagents"], { subagentIds: [taskId] });

  /** A refusal for a pinned commit no remote there has, naming the remote this branch is on. */
  const withParentRemote = (parentThreadId: ThreadId, error: OrchestratorMcpFailure) =>
    !error.message.includes(DelegatedWorktreeBase.MISSING_BASE_REFUSAL)
      ? Effect.succeed(error)
      : Effect.gen(function* () {
          const parent = yield* threads.getThreadRecords(parentThreadId, []);
          const checkout =
            parent.thread.worktreePath ??
            Option.getOrUndefined(yield* projects.getById(parent.thread.projectId))?.workspaceRoot;
          const remote =
            checkout === undefined
              ? undefined
              : yield* DelegatedWorktreeBase.upstreamRemote(checkout).pipe(
                  Effect.provideService(GitVcsDriver.GitVcsDriver, git),
                );
          return remote === undefined
            ? error
            : new OrchestratorMcpFailure({
                code: error.code,
                message: `${error.message} Add the remote this branch is pushed to there: ${remote}.`,
                ...(error.requestId === undefined ? {} : { requestId: error.requestId }),
                ...(error.lastConfirmedStage === undefined
                  ? {}
                  : { lastConfirmedStage: error.lastConfirmedStage }),
                ...(error.launchReceipt === undefined
                  ? {}
                  : { launchReceipt: error.launchReceipt }),
              });
        }).pipe(Effect.orElseSucceed(() => error));

  /** The peer's project with this thread's repository, or the one the caller named. */
  const resolveRemoteProject = Effect.fn("RemoteDelegation.resolveRemoteProject")(function* (
    scope: ThreadScope,
    environmentId: EnvironmentId,
    parentProjectId: ProjectId,
    requested: ProjectId | undefined,
  ) {
    if (requested !== undefined) return requested;
    const here = yield* projects.getById(parentProjectId).pipe(
      Effect.map(Option.getOrUndefined),
      Effect.orElseSucceed(() => undefined),
    );
    // The project's own identity is a one-minute cache that reads blank when
    // cold, so resolve it here, as the other side's t3_project_list does.
    const identity =
      here === undefined
        ? null
        : yield* repositoryIdentities
            .resolve(here.workspaceRoot)
            .pipe(Effect.orElseSucceed(() => null));
    if (identity === null) {
      return yield* new OrchestratorMcpFailure({
        code: "target_required",
        message: "Pass target.projectId: this thread's project has no repository to match there.",
      });
    }
    const rows: Array<ProjectListRow> = [];
    let cursor: number | null = 0;
    while (cursor !== null) {
      const listed: Tool.Success<typeof ProjectToolkit.tools.t3_project_list> =
        yield* forwarding.call(scope, ProjectToolkit.tools.t3_project_list, environmentId, {
          cursor,
          limit: 100,
        });
      rows.push(...listed.projects);
      cursor = listed.nextCursor;
    }
    const matches = projectsWithRepository(rows, identity);
    if (matches.length === 1) return matches[0]!.id;
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message:
        matches.length === 0
          ? `No project there has this repository (${repositoryGroupingKeyOf(identity)}). Pass target.projectId; t3_project_list with this environmentId lists them.`
          : `Several projects there have this repository: ${matches.map((project) => `${project.title} (${project.id})`).join(", ")}. Pass target.projectId.`,
    });
  });

  /** The instance there of the driver the caller named, preferring the one this thread runs on, as a task here does. */
  const resolveRemoteInstance = Effect.fn("RemoteDelegation.resolveRemoteInstance")(function* (
    scope: ThreadScope,
    environmentId: EnvironmentId,
    requested: {
      readonly driverKind: ProviderDriverKind;
      readonly providerInstanceId: ProviderInstanceId | undefined;
      readonly inheritedInstanceId: ProviderInstanceId;
    },
  ) {
    const { providers } = yield* forwarding.call(scope, RemoteCapabilitiesTool, environmentId, {});
    if (requested.providerInstanceId !== undefined) {
      const named = providers.find(
        (provider) => provider.providerInstanceId === requested.providerInstanceId,
      );
      if (named !== undefined && named.driverKind !== requested.driverKind) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Provider instance ${named.providerInstanceId} there uses driver ${named.driverKind}, not ${requested.driverKind}.`,
        });
      }
      return requested.providerInstanceId;
    }
    const candidates = providers.filter(
      (provider) => provider.driverKind === requested.driverKind && provider.canRunChildTask,
    );
    const chosen =
      candidates.find(
        (provider) => provider.providerInstanceId === requested.inheritedInstanceId,
      ) ?? candidates[0];
    if (chosen === undefined) {
      return yield* new OrchestratorMcpFailure({
        code: "provider_unavailable",
        message: `No instance of driver ${requested.driverKind} there can run a child task. orchestrator_capabilities with this environmentId lists its providers.`,
      });
    }
    return chosen.providerInstanceId;
  });

  const singleCommandId = (scope: ThreadScope, key: string) =>
    CommandId.make(
      `command:mcp:${encodeURIComponent(`thread:${hereId}:${scope.thread.threadId}`)}:remote-delegate:${encodeURIComponent(key)}`,
    );
  const acceptedAsTask: RemoteDelegation["Service"]["acceptedAsTask"] = (scope, key) =>
    threads.hasReceipt(singleCommandId(scope, key)).pipe(Effect.orElseSucceed(() => false));

  /** Options travel in a model selection, so without a named model they cannot reach Prism there. */
  const optionsWithoutModel = (target: { readonly model?: unknown; readonly options?: unknown }) =>
    target.model === undefined && target.options !== undefined
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "Without target.model, Prism there picks the model and its options. Pass target.model, or omit target.options.",
          }),
        )
      : Effect.void;

  const delegateGroup: RemoteDelegation["Service"]["delegateGroup"] = Effect.fn(
    "RemoteDelegation.delegateGroup",
  )(function* (scope, input, group) {
    // A committed group replays before this, so only a new one is refused.
    yield* optionsWithoutModel(input.target);
    const threadId = scope.thread.threadId;
    const parent = yield* threads
      .getThreadRecords(threadId, ["runs", "subagents"], {
        runStatuses: ThreadManagement.ACTIVE_RUN_STATUSES,
      })
      .pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; any failed read is reported as thread not found
            new OrchestratorMcpFailure({
              code: "thread_not_found",
              message: "The calling thread was not found.",
            }),
        ),
      );
    const parentRun = parent.runs
      .filter(ThreadManagement.isActiveRun)
      .toSorted((left, right) => right.ordinal - left.ordinal)[0];
    if (
      parentRun === undefined ||
      parentRun.rootNodeId === null ||
      parentRun.providerInstanceId !== scope.thread.providerInstanceId
    )
      return yield* new OrchestratorMcpFailure({
        code: "parent_not_active",
        message: "Delegated tasks require an active run owned by this MCP provider session.",
      });
    const parentModes = McpInvocationContext.applyRuntimeModeCeiling(
      parent.thread,
      scope.runtimeModeCeiling,
    );
    const { target } = input;
    const interactionMode =
      input.interactionMode === undefined || input.interactionMode === "inherit"
        ? parentModes.interactionMode
        : yield* resolveInteractionMode(parentModes.interactionMode, input.interactionMode);
    const projectId = yield* resolveRemoteProject(
      scope,
      target.environmentId,
      parent.thread.projectId,
      target.projectId,
    );
    const link = yield* links.get(target.environmentId).pipe(
      Effect.map(Option.getOrUndefined),
      Effect.mapError(
        (error) =>
          new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
      ),
    );
    if (link === undefined)
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "The destination is no longer linked here.",
      });
    yield* requireLifecycle(target.environmentId, link.launchIdentity);
    // The Colors and their modes, read once there; nothing is recorded or launched yet.
    const there = yield* forwarding.call(scope, RemoteCapabilitiesTool, target.environmentId, {
      prismColors: {
        projectId,
        role: group.role,
        ...(input.lane === undefined ? {} : { lane: input.lane }),
        count: group.run,
      },
    });
    if (there.runGroupColors !== 1 || there.prismColors === undefined)
      return yield* new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `${link.label} runs an older version that cannot run a Run group. Update it there, or name target.model to run one Color.`,
      });
    // Every member's mode stays within this thread, the link's access and the caller's mode there:
    // an inherited one steps down per Color as a local group's does, an explicit one is refused.
    const ceiling = [
      parentModes.runtimeMode,
      link.access === "read-only" ? ("approval-required" as const) : link.access,
      there.runtimeMode,
    ].toSorted((left, right) => runtimeModeRank(left) - runtimeModeRank(right))[0]!;
    const colors = yield* Effect.forEach(there.prismColors.colors, (color) =>
      resolveRuntimeMode(ceiling, input.runtimeMode, {
        modelSelection: color.modelSelection,
        supportedRuntimeModes: color.supportedRuntimeModes,
      }).pipe(Effect.map((runtimeMode) => ({ ...color, runtimeMode }))),
    );
    const resolvedPurpose = yield* PurposeAdmission.resolveDelegatedPurposeIntent({
      intent: input.purposeIntent,
      selection: parent.thread.purposeSelection,
      parentThreadId: parent.thread.id,
      parentRun,
      nativeSubagents: parent.subagents,
    }).pipe(
      Effect.mapError(
        (error) => new OrchestratorMcpFailure({ code: "invalid_request", message: error.message }),
      ),
    );
    const requestNamespace = threadRequestNamespace(hereId, scope.thread.threadId);
    const title = input.title ?? parent.thread.title;
    const [first, ...rest] = colors.map((color, index) => {
      const launchId = runGroupMember(group.commandId, group.groupId, index).idSeed;
      const launch = {
        lifecycleVersion: 1 as const,
        requestNamespace,
        clientRequestId: `delegate-group:${scope.thread.threadId}:${group.key}:${index}`,
        linkIdentity: link.launchIdentity,
        capabilities: peerCapabilities(scope.capabilities),
        projectId,
        title,
        // Omitted options mean the ones saved there, so a Color without any says so.
        modelSelection: {
          ...color.modelSelection,
          options: color.modelSelection.options ?? [],
        },
        prismRole: group.role,
        ...(input.lane === undefined ? {} : { lane: input.lane }),
        runtimeMode: color.runtimeMode,
        interactionMode,
        delegatedFrom: {
          environmentId: hereId,
          threadId: parent.thread.id,
          title: parent.thread.title,
          purposeLaunch: {
            environmentId: hereId,
            threadId: parent.thread.id,
            runId: parentRun.id,
            launchId,
            purpose: resolvedPurpose.purpose,
          },
        },
      };
      return {
        modelSelection: color.modelSelection,
        remoteChild: {
          environmentId: target.environmentId,
          label: link.label,
          title,
          launch,
        } satisfies OrchestrationV2RemoteTaskChild,
      };
    });
    // Recording the group and starting every member's follower is one step: a member that
    // fails or hangs first never keeps another from launching, and no network wait is inside.
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        yield* threads
          .dispatch({
            type: "delegated_task.remote.group.request",
            ...(input.purposeIntent === undefined ? {} : { purposeIntent: input.purposeIntent }),
            commandId: group.commandId,
            parentThreadId: scope.thread.threadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            groupId: group.groupId,
            task: taskPrompt(input),
            ...(input.title === undefined ? {} : { title: input.title }),
            driver: ProviderDriverKind.make("remote"),
            members: [first!, ...rest],
            completionWake: input.mode === "wait" ? "settled_only" : "always",
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: `Unable to create Run group: ${error.message}`,
                }),
            ),
          );
        const members = (yield* threads.getThreadRecords(scope.thread.threadId, ["subagents"]).pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: "Unable to read the recorded Run group.",
              }),
          ),
        )).subagents.filter(
          (task) => task.origin === "app_owned" && task.runGroupId === group.groupId,
        );
        yield* ensureFollowing(
          scope.thread.threadId,
          members.map((task) => task.id),
        );
        return members.map((task) => task.id);
      }),
    );
  });

  const ensureFollowing: RemoteDelegation["Service"]["ensureFollowing"] = (
    parentThreadId,
    taskIds,
  ) =>
    Effect.forEach(
      taskIds,
      (taskId) => follow(parentThreadId, taskId).pipe(Effect.forkIn(followers)),
      { discard: true },
    );

  const delegate: RemoteDelegation["Service"]["delegate"] = Effect.fn("RemoteDelegation.delegate")(
    function* (scope, input) {
      const parent = yield* threads
        .getThreadRecords(scope.thread.threadId, ["runs"], {
          runStatuses: ThreadManagement.ACTIVE_RUN_STATUSES,
        })
        .pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "thread_not_found",
                message: "The calling thread was not found.",
              }),
          ),
        );
      const parentRun = parent.runs
        .filter(ThreadManagement.isActiveRun)
        .toSorted((left, right) => right.ordinal - left.ordinal)[0];
      if (
        parentRun === undefined ||
        parentRun.rootNodeId === null ||
        parentRun.providerInstanceId !== scope.thread.providerInstanceId
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "parent_not_active",
          message: "Delegated tasks require an active run owned by this MCP provider session.",
        });
      }
      const parentNodeId = parentRun.rootNodeId;
      const parentModes = McpInvocationContext.applyRuntimeModeCeiling(
        parent.thread,
        scope.runtimeModeCeiling,
      );
      const { target } = input;
      const modelSelection =
        target.model === undefined
          ? undefined
          : {
              instanceId:
                target.driverKind === undefined
                  ? (target.providerInstanceId ?? parent.thread.modelSelection.instanceId)
                  : yield* resolveRemoteInstance(scope, target.environmentId, {
                      driverKind: target.driverKind,
                      providerInstanceId: target.providerInstanceId,
                      inheritedInstanceId: parent.thread.modelSelection.instanceId,
                    }),
              model: target.model,
              ...(target.options === undefined ? {} : { options: target.options }),
            };
      // Explicit modes are checked against this thread. Inherited modes are
      // resolved below against the link before storing the launch intent.
      const runtimeMode =
        input.runtimeMode === undefined || input.runtimeMode === "inherit"
          ? undefined
          : yield* resolveRuntimeMode(parentModes.runtimeMode, input.runtimeMode);
      const interactionMode =
        input.interactionMode === undefined || input.interactionMode === "inherit"
          ? undefined
          : yield* resolveInteractionMode(parentModes.interactionMode, input.interactionMode);
      const projectId = yield* resolveRemoteProject(
        scope,
        target.environmentId,
        parent.thread.projectId,
        target.projectId,
      );
      // One key for the launch there and the record here, so a retry finds both.
      // The parent and key survive provider credential rotation. The launch
      // keeps its original link generation, checked on every recovery.
      const key = input.clientRequestId ?? (yield* random.uuidV4());
      const task = taskPrompt(input);
      const link = yield* links.get(target.environmentId).pipe(
        Effect.map(Option.getOrUndefined),
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
        ),
      );
      if (link === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The destination is no longer linked here.",
        });
      }
      const tasks = (yield* threads.getThreadRecords(scope.thread.threadId, ["subagents"]).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "Unable to read the originating task identity.",
            }),
        ),
      )).subagents;
      const existing = tasks.find(
        (task) =>
          task.remoteChild?.launch?.clientRequestId === `delegate:${scope.thread.threadId}:${key}`,
      );
      if (
        existing?.remoteChild?.launch !== undefined &&
        (existing.remoteChild.environmentId !== target.environmentId ||
          existing.remoteChild.launch.linkIdentity !== link.launchIdentity)
      )
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            "This task key belongs to its original destination and link generation; it cannot be replayed through a replacement grant.",
        });
      if (existing === undefined || existing.remoteChild?.launch?.lifecycleVersion === 1)
        yield* requireLifecycle(target.environmentId, link.launchIdentity);
      // A worktree there starts at this checkout's exact commit, as a task here does. A
      // retry replays the recorded launch, so only the first request resolves it.
      const isolated = input.isolation === "worktree" && existing === undefined;
      const parentCheckout = isolated
        ? (parent.thread.worktreePath ??
          (yield* projects.getById(parent.thread.projectId).pipe(
            Effect.map(Option.getOrUndefined),
            Effect.orElseSucceed(() => undefined),
          ))?.workspaceRoot)
        : undefined;
      if (isolated && parentCheckout === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Unable to resolve the parent checkout commit.",
        });
      const worktreeBase =
        parentCheckout === undefined
          ? undefined
          : yield* DelegatedWorktreeBase.resolveBase(parentCheckout).pipe(
              Effect.provideService(GitVcsDriver.GitVcsDriver, git),
            );
      // Keep the original inherited modes across recovery, even if the parent
      // is later raised. Forwarding still checks the current parent's limits.
      const linkRuntimeMode =
        link?.access === "read-only"
          ? "approval-required"
          : (link?.access ?? parentModes.runtimeMode);
      const inheritedRuntimeMode =
        runtimeModeRank(linkRuntimeMode) < runtimeModeRank(parentModes.runtimeMode)
          ? linkRuntimeMode
          : parentModes.runtimeMode;
      const commandId = singleCommandId(scope, key);
      const isRetry = yield* threads.hasReceipt(commandId);
      if (!isRetry) yield* optionsWithoutModel(target);
      const prismRole =
        input.prismRole === undefined
          ? Prism.delegatedPrismRole(input.role)
          : admitDelegateRole(input.prismRole, isRetry);
      if (prismRole === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: PRISM_DELEGATE_ROLE_ERROR,
        });
      const resolvedPurpose = yield* PurposeAdmission.resolveDelegatedPurposeIntent({
        intent: input.purposeIntent,
        selection: parent.thread.purposeSelection,
        parentThreadId: parent.thread.id,
        parentRun,
        nativeSubagents: tasks,
        requireReference: prismRole === "worker" && !isRetry,
      }).pipe(
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({ code: "invalid_request", message: error.message }),
        ),
      );
      const launchNamespace = threadRequestNamespace(hereId, scope.thread.threadId);
      const earlier = (yield* threads.getThreadRecords(scope.thread.threadId, ["subagents"]).pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "Unable to read prior delegated launches.",
            }),
        ),
      )).subagents.find(
        (task) =>
          (task.remoteChild?.launch?.requestNamespace === launchNamespace ||
            task.remoteChild?.launch?.requestNamespace === scope.requestNamespace) &&
          task.remoteChild.launch.clientRequestId === `delegate:${scope.thread.threadId}:${key}`,
      )?.remoteChild?.launch;
      if (earlier !== undefined && !toolAllowlistsEqual(input.tools, earlier.tools))
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Launch tool allowlist changed.",
        });
      if (input.tools !== undefined) {
        const modeError = toolPolicyModeRejection({
          runtimeMode: runtimeMode ?? inheritedRuntimeMode,
          interactionMode: interactionMode ?? parent.thread.interactionMode,
        });
        if (modeError !== undefined)
          return yield* new OrchestratorMcpFailure({ code: "invalid_request", message: modeError });
      }
      let safeTools = earlier?.tools;
      if (input.tools !== undefined && earlier === undefined) {
        if (Option.isNone(configs))
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Thread MCP configuration service is unavailable.",
          });
        safeTools = yield* configs.value.prepare(input.tools).pipe(
          Effect.mapError(
            () =>
              // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
              new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Thread MCP configuration could not be saved.",
              }),
          ),
        );
      }
      const launch = {
        lifecycleVersion: 1 as const,
        ...(input.bare === undefined ? {} : { bare: input.bare }),
        ...(safeTools === undefined ? {} : { tools: safeTools }),
        requestNamespace: launchNamespace,
        clientRequestId: `delegate:${scope.thread.threadId}:${key}`,
        linkIdentity: link.launchIdentity,
        capabilities: peerCapabilities(scope.capabilities),
        projectId,
        title: input.title ?? parent.thread.title,
        ...(modelSelection === undefined ? {} : { modelSelection }),
        prismRole,
        ...(input.lane === undefined ? {} : { lane: input.lane }),
        ...(worktreeBase !== undefined
          ? {
              workspaceStrategy: {
                type: "worktree" as const,
                baseRef: worktreeBase,
                startFromOrigin: false,
              },
            }
          : input.workspaceStrategy === undefined
            ? { workspaceStrategy: { type: "root" as const } }
            : { workspaceStrategy: input.workspaceStrategy }),
        runtimeMode: runtimeMode ?? inheritedRuntimeMode,
        interactionMode: interactionMode ?? parentModes.interactionMode,
        delegatedFrom: {
          environmentId: hereId,
          threadId: parent.thread.id,
          title: parent.thread.title,
          purposeLaunch: {
            environmentId: hereId,
            threadId: parent.thread.id,
            runId: parentRun.id,
            launchId: commandId,
            purpose: resolvedPurpose.purpose,
          },
        },
      };
      const remoteChild: OrchestrationV2RemoteTaskChild = {
        environmentId: target.environmentId,
        label: link?.label ?? target.environmentId,
        title: launch.title,
        launch,
      };
      const recorded = yield* threads
        .dispatch({
          type: "delegated_task.remote.request",
          ...(input.purposeIntent === undefined ? {} : { purposeIntent: input.purposeIntent }),
          commandId,
          parentThreadId: scope.thread.threadId,
          parentRunId: parentRun.id,
          parentNodeId,
          task,
          ...(input.title === undefined ? {} : { title: input.title }),
          // The driver runs there; this side only labels the task with it.
          driver: ProviderDriverKind.make("remote"),
          ...(launch.modelSelection === undefined ? {} : { modelSelection: launch.modelSelection }),
          remoteChild,
          completionWake: input.mode === "wait" ? "settled_only" : "always",
        })
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: `Unable to record the delegated task: ${error.message}`,
              }),
          ),
        );
      const taskEvent = recorded.storedEvents.find(
        (stored) => stored.event.type === "subagent.updated",
      );
      const taskId =
        taskEvent?.event.type === "subagent.updated"
          ? taskEvent.event.payload.id
          : // A replayed request recorded the task the first time.
            yield* threads.getThreadRecords(scope.thread.threadId, ["subagents"]).pipe(
              Effect.map(
                ({ subagents }) =>
                  subagents.find(
                    (task) =>
                      task.remoteChild?.launch?.requestNamespace === launch.requestNamespace &&
                      task.remoteChild.launch.clientRequestId === launch.clientRequestId,
                  )?.id,
              ),
              Effect.orElseSucceed(() => undefined),
            );
      if (taskId === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The delegated task was not recorded.",
        });
      }
      yield* launchPending(scope.thread.threadId, taskId).pipe(
        Effect.ensuring(follow(scope.thread.threadId, taskId).pipe(Effect.forkIn(followers))),
      );
      return { taskId };
    },
  );

  /**
   * Completes `task` here with its remote thread's final state, one command per attempt so a failure
   * never blocks the next. A report refused because the task already has its result is done;
   * `stoppedThere` records that nothing is left to stop there.
   */
  const complete = Effect.fn("RemoteDelegation.complete")(function* (
    parentThreadId: ThreadId,
    taskId: NodeId,
    status: "completed" | "failed" | "cancelled" | "interrupted",
    result: string,
    stoppedThere: "ran-out" | "stopped" | undefined,
    launchError?: string,
    answer?: {
      readonly runId: RunId;
      readonly executedModel: string | undefined;
    },
  ) {
    const attempt = yield* random.uuidV4();
    yield* threads
      .dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make(`command:remote-task-complete:${taskId}:${attempt}`),
        parentThreadId,
        taskId,
        status,
        result,
        ...(stoppedThere === undefined ? {} : { stoppedThere }),
        ...(launchError === undefined ? {} : { launchError }),
        ...(answer === undefined ? {} : { remoteResultRunId: answer.runId }),
        ...(answer?.executedModel === undefined ? {} : { executedModel: answer.executedModel }),
      })
      .pipe(
        Effect.catch((error) =>
          readTaskRecords(parentThreadId, taskId).pipe(
            Effect.flatMap(({ subagents }) =>
              subagents.find((task) => task.id === taskId)?.result != null
                ? Effect.void
                : Effect.fail(error),
            ),
          ),
        ),
      );
  });

  // One server owns these tasks, so an in-process lock orders every launch and its settlement.
  const launchLocks = yield* KeyedLock.make<NodeId>();
  const sentLaunches = new Set<NodeId>();

  /** Replays the stored launch identity; a different follower namespace would launch another child. */
  const launchPending = Effect.fn("RemoteDelegation.launchPending")(
    function* (parentThreadId: ThreadId, taskId: NodeId) {
      let records = yield* readTaskRecords(parentThreadId, taskId);
      let task = records.subagents.find((candidate) => candidate.id === taskId);
      // A cancel admitted before the launch was sent settles it as never started; nothing is sent.
      if (
        task?.remoteChild?.cancelIntent !== undefined &&
        task.remoteChild.threadId === undefined &&
        task.remoteChild.launchStarted !== true
      ) {
        yield* recoverIntent(parentThreadId, task);
        return;
      }
      if (
        task?.remoteChild === undefined ||
        task.remoteChild.threadId !== undefined ||
        (task.result !== null && task.remoteChild.stoppedThere === true)
      ) {
        sentLaunches.delete(taskId);
        return;
      }
      const launch = task.remoteChild.launch;
      if (launch === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The pending remote task has no launch inputs.",
        });
      }
      let firstAttempt = false;
      if (task.remoteChild.launchStarted !== true) {
        // The parent's dispatch lock orders this against Stop/cancel. Once committed,
        // acceptance is uncertain until the same key returns a destination receipt.
        if (task.result !== null) {
          yield* observe(parentThreadId, taskId, {
            stop: {
              requestId: task.remoteChild.stop?.requestId ?? `not-sent:${taskId}`,
              state: "not_started",
            },
          });
          yield* complete(
            parentThreadId,
            taskId,
            terminalStatus(task.status),
            task.result,
            "stopped",
          );
          return;
        }
        const marked = yield* threads
          .dispatch({
            type: "delegated_task.remote.launch",
            commandId: CommandId.make(`command:remote-task-launch:${taskId}`),
            parentThreadId,
            taskId,
          })
          .pipe(
            Effect.catch((error) =>
              readTaskRecords(parentThreadId, taskId).pipe(
                Effect.flatMap(({ subagents }) =>
                  subagents.find((candidate) => candidate.id === taskId)?.result != null
                    ? Effect.void
                    : Effect.fail(error),
                ),
              ),
            ),
          );
        firstAttempt =
          marked !== undefined && marked.replayed !== true && !sentLaunches.has(taskId);
        records = yield* readTaskRecords(parentThreadId, taskId);
        task = records.subagents.find((candidate) => candidate.id === taskId);
        if (task?.remoteChild?.launchStarted !== true) {
          if (task?.result != null) {
            yield* observe(parentThreadId, taskId, {
              stop: {
                requestId: task.remoteChild?.stop?.requestId ?? `not-sent:${taskId}`,
                state: "not_started",
              },
            });
            yield* complete(
              parentThreadId,
              taskId,
              terminalStatus(task.status),
              task.result,
              "stopped",
            );
          }
          return;
        }
      }
      const remote = task.remoteChild;
      if (remote === undefined || (task.result !== null && remote.stoppedThere === true)) return;
      const scope: ThreadScope = {
        ...followScope(
          { threadId: parentThreadId, providerInstanceId: records.thread.providerInstanceId },
          remote,
        ),
        requestNamespace: launch.requestNamespace,
        capabilities: new Set(launch.capabilities ?? ["orchestration"]),
      };
      const dispatch: { stage: "not_sent" | PeerMcpClient.PeerDispatchStage } = {
        stage: "not_sent",
      };
      const launched = yield* Effect.gen(function* () {
        let tools: import("@t3tools/contracts/threadTools").ThreadToolsRequest | undefined;
        if (launch.tools !== undefined) {
          let mcpServers: import("@t3tools/contracts/threadTools").ThreadMcpServers | undefined;
          if (launch.tools.mcpConfigId !== undefined) {
            if (Option.isNone(configs))
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Thread MCP configuration service is unavailable.",
              });
            mcpServers = yield* configs.value.read(launch.tools.mcpConfigId).pipe(
              Effect.mapError(
                () =>
                  // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                  new OrchestratorMcpFailure({
                    code: "invalid_request",
                    message: "Thread MCP configuration is unavailable.",
                  }),
              ),
            );
          }
          tools = {
            allow: launch.tools.allow,
            ...(mcpServers === undefined ? {} : { mcpServers }),
          };
        }

        if (launch.lifecycleVersion === 1)
          yield* requireLifecycle(remote.environmentId, launch.linkIdentity);
        return yield* forwarding.call(
          scope,
          ProjectToolkit.tools.t3_thread_launch,
          remote.environmentId,
          {
            projectId: launch.projectId,
            ...(launch.bare === undefined ? {} : { bare: launch.bare }),
            ...(tools === undefined ? {} : { tools }),
            title: launch.title,
            ...(launch.modelSelection === undefined
              ? {}
              : { modelSelection: launch.modelSelection }),
            ...(launch.prismRole === undefined ? {} : { prismRole: launch.prismRole }),
            ...(launch.lane === undefined ? {} : { lane: launch.lane }),
            ...(launch.workspaceStrategy === undefined
              ? {}
              : { workspaceStrategy: launch.workspaceStrategy }),
            ...(launch.runtimeMode === undefined ? {} : { runtimeMode: launch.runtimeMode }),
            ...(launch.interactionMode === undefined
              ? {}
              : { interactionMode: launch.interactionMode }),
            delegatedFrom: launch.delegatedFrom,
            ...(launch.delegatedFrom.purposeLaunch === undefined
              ? {}
              : {
                  purposeIntent: { version: 1, intent: { type: "inherit" } },
                }),
            message: task.prompt,
            clientRequestId: launch.clientRequestId,
          },
          {
            expectedLinkIdentity: launch.linkIdentity,
            taskId,
            onDispatch: (stage) => {
              if (stage === "sent") sentLaunches.add(taskId);
              dispatch.stage = stage;
            },
          },
        );
      }).pipe(
        // The destination cannot name the remote it lacks; this checkout's branch can.
        Effect.catchTags({
          OrchestratorMcpFailure: (error) => Effect.flip(withParentRemote(parentThreadId, error)),
        }),
        Effect.catchTags({
          OrchestratorMcpFailure: (error) => {
            if ((firstAttempt && dispatch.stage !== "sent") || error.launchReceipt === "absent") {
              // The destination never received it: an outstanding cancel settles as never started.
              const notStarted = readTaskRecords(parentThreadId, taskId).pipe(
                Effect.flatMap(({ subagents }) => {
                  const current = subagents.find((candidate) => candidate.id === taskId);
                  const stop = current?.remoteChild?.stop;
                  return current?.remoteChild?.cancelIntent === undefined || stop === undefined
                    ? Effect.void
                    : observe(parentThreadId, taskId, {
                        stop: { ...stop, state: "not_started" },
                      });
                }),
              );
              return notStarted.pipe(
                Effect.andThen(
                  complete(
                    parentThreadId,
                    taskId,
                    "failed",
                    error.message,
                    "stopped",
                    error.message,
                  ),
                ),
                Effect.andThen(Effect.fail(error)),
              );
            }
            if (isFinal(error) || isModeRefusal(error) || error.code === "invalid_request") {
              const message = `${error.message} The remote launch could not be confirmed. If it was already accepted, work may still be running on ${remote.label}.`;
              return complete(parentThreadId, taskId, "failed", message, undefined, message).pipe(
                Effect.andThen(Effect.fail(error)),
              );
            }
            return Effect.fail(error);
          },
        }),
      );
      yield* threads.dispatch({
        type: "delegated_task.remote.attach",
        commandId: CommandId.make(`command:remote-task-attach:${taskId}:${launched.threadId}`),
        parentThreadId,
        taskId,
        environmentId: remote.environmentId,
        threadId: launched.threadId,
        runId: launched.runId,
        modelSelection: launched.modelSelection,
        ...(launched.driver === undefined ? {} : { driver: launched.driver }),
      });
      sentLaunches.delete(taskId);
    },
    (effect, _parentThreadId, taskId) => launchLocks.withLock(taskId, effect),
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to reconcile the remote task's launch.",
          }),
    ),
  );

  /**
   * How this environment reaches a task's thread there: as the parent
   * thread, under one namespace per parent, so a stop sent again after a
   * restart or a dropped route is recorded there once.
   */
  const followScope = (
    parent: { readonly threadId: ThreadId; readonly providerInstanceId: ProviderInstanceId },
    remote: Pick<OrchestrationV2RemoteTaskChild, "threadId">,
  ): ThreadScope => ({
    environmentId: hereId,
    requestNamespace: `remote-task:${parent.threadId}`,
    thread: {
      threadId: parent.threadId,
      providerSessionId: `remote-task:${remote.threadId}`,
      providerInstanceId: parent.providerInstanceId,
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 0,
  });

  /**
   * The other machine may have no link back, so this side watches the run it was told had started.
   * A refusal comes as the turn starts, so a run still running after a whole wait was accepted.
   */
  const tellIfRefused = Effect.fn("RemoteDelegation.tellIfRefused")(
    function* (
      sender: ThreadScope["thread"],
      environmentId: EnvironmentId,
      text: string,
      sent: OrchestratorMcpThreadSendResult,
    ) {
      const { threadId, runId } = sent;
      if (runId === null) return;
      let underWay = false;
      while (true) {
        const waited = yield* forwarding
          .waitForThread(followScope(sender, { threadId }), environmentId, {
            threadId,
            runId,
            timeoutMs: REFUSAL_WAIT_MS,
          })
          .pipe(
            // Every other code is a refusal no retry changes.
            Effect.retry({
              schedule: followRetry,
              while: (error) => error.code === "orchestration_error",
            }),
          );
        if (!waited.timedOut) {
          if (waited.failureCode !== ORCHESTRATION_V2_BACKGROUND_WORK_RUNNING_CODE) return;
          break;
        }
        if (underWay) return;
        underWay = !["queued", "preparing", "starting"].includes(waited.status);
      }
      const { thread } = yield* threads.getThreadRecords(sender.threadId, []);
      if (thread.archivedAt !== null || thread.deletedAt !== null) return;
      const key = `refused-message:${environmentId}:${threadId}:${sent.messageId}`;
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:${key}`),
        threadId: sender.threadId,
        messageId: MessageId.make(`message:${key}`),
        ...refusedMessageNotice({ threadId, environmentId }, text),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    },
    Effect.timeoutOption(REFUSAL_WATCH_LIMIT),
    Effect.ignoreCause({ log: true }),
  );

  const watchRefusal: RemoteDelegation["Service"]["watchRefusal"] = Effect.fn(
    "RemoteDelegation.watchRefusal",
  )(function* (scope, environmentId, message, sent) {
    const sender = scope.thread;
    if (sender === undefined || sent.delivery === "steered") return;
    yield* Effect.gen(function* () {
      const { subagents } = yield* threads.getThreadRecords(sender.threadId, ["subagents"]);
      // A task's own follower already reports how each later run there ended.
      const followed = subagents.some(
        ({ remoteChild }) =>
          remoteChild?.environmentId === environmentId && remoteChild.threadId === sent.threadId,
      );
      if (!followed) yield* tellIfRefused(sender, environmentId, message, sent);
    }).pipe(Effect.ignoreCause({ log: true }), Effect.forkIn(followers));
  });

  /**
   * Finds the last reply and error of `runId` on the task's thread there, newest page first.
   * Items are stored in run order, so the read ends at the result or at an earlier run's item.
   */
  const findNewestFirst = Effect.fnUntraced(function* (
    scope: ThreadScope,
    remote: OrchestrationV2RemoteTaskChild & { readonly threadId: ThreadId },
    runId: RunId | null,
    failed: boolean,
  ) {
    let reply: OrchestratorMcpThreadTimelineItem | undefined;
    let error: OrchestratorMcpThreadTimelineItem | undefined;
    let run: OrchestratorMcpThreadRun | undefined;
    let olderRuns: ReadonlySet<RunId> = new Set();
    let seen = false;
    let oldest: OrchestratorMcpThreadTimelineItem | undefined;
    let beforePosition = Number.MAX_SAFE_INTEGER;
    while (true) {
      const read = yield* forwarding.readThread(scope, remote.environmentId, {
        threadId: remote.threadId,
        view: failed ? "activity" : "messages",
        limit: 100,
        beforePosition,
        // Only the newest page is likely to hold the result; a later one is read for its ids.
        ...(oldest === undefined
          ? { runLimit: 50, maxCharsPerItem: 20_000 }
          : { maxCharsPerItem: 1 }),
      });
      // Pages overlap by one item. Without it, a late item of an older run moved the positions.
      if (oldest !== undefined && !read.items.some((item) => item.itemId === oldest?.itemId)) {
        reply = undefined;
        seen = false;
        oldest = undefined;
        beforePosition = Number.MAX_SAFE_INTEGER;
        continue;
      }
      // Nothing is newer than the newest page, so this peer ignored the cursor and read forward.
      if (beforePosition === Number.MAX_SAFE_INTEGER && read.hasMore) return undefined;
      const current = read.recentRuns.find((candidate) => candidate.runId === runId);
      if (current !== undefined) {
        run = current;
        olderRuns = new Set(
          read.recentRuns
            .filter((candidate) => candidate.ordinal < current.ordinal)
            .map((candidate) => candidate.runId),
        );
      }
      const own = read.items.filter((item) => runId === null || item.runId === runId);
      reply ??= own.findLast((item) => item.type === "assistant_message");
      if (failed) error = own.findLast((item) => item.type === "error");
      if ((failed ? error : reply) !== undefined) break;
      // A steer can wait among another run's items, so a user message marks no boundary.
      const placed = read.items.filter(
        (item) => item.runId !== null && item.type !== "user_message",
      );
      seen ||= placed.some((item) => item.runId === runId);
      if (placed.some((item) => item.runId !== null && olderRuns.has(item.runId))) break;
      if (runId !== null && seen && placed[0] !== undefined && placed[0].runId !== runId) break;
      oldest = read.items[0];
      if (oldest === undefined || read.earlierPosition == null) break;
      // An item too large to share a page with the next one is stepped over instead.
      if (oldest.position + 1 < beforePosition) beforePosition = oldest.position + 1;
      else {
        beforePosition = oldest.position;
        oldest = undefined;
      }
    }
    return { reply, error, run };
  });

  /** The same for a peer too old to page backwards: scans the thread from its start. */
  const findOldestFirst = Effect.fnUntraced(function* (
    scope: ThreadScope,
    remote: OrchestrationV2RemoteTaskChild & { readonly threadId: ThreadId },
    runId: RunId | null,
    failed: boolean,
    probeSuccess: boolean,
  ) {
    let reply: OrchestratorMcpThreadTimelineItem | undefined;
    let error: OrchestratorMcpThreadTimelineItem | undefined;
    // Linked peers read newest first without a cursor, so this scan runs forward. It starts
    // after position 0, the message that started the thread, which no run's reply can precede;
    // older peers refuse -1.
    let afterPosition = 0;
    let run: OrchestratorMcpThreadRun | undefined;
    let remainingItems = 0;
    let tailProbed = false;
    while (true) {
      const read = yield* forwarding.readThread(scope, remote.environmentId, {
        threadId: remote.threadId,
        view: failed ? "activity" : "messages",
        limit: 100,
        runLimit: 50,
        // Keep the first and expected final activity pages whole. A result on a
        // middle page then needs an extra text read after the scan.
        maxCharsPerItem: failed && remainingItems > 100 ? 1 : 20_000,
        afterPosition,
      });
      run ??= read.recentRuns.find((candidate) => candidate.runId === runId);
      reply =
        read.items.findLast(
          (item) => item.type === "assistant_message" && (runId === null || item.runId === runId),
        ) ?? reply;
      if (failed) {
        error =
          read.items.findLast(
            (item) => item.type === "error" && (runId === null || item.runId === runId),
          ) ?? error;
      }
      if (!read.hasMore || read.nextPosition === null) break;
      if (!failed && probeSuccess && !tailProbed) {
        tailProbed = true;
        const tailPosition = Math.floor((read.thread.itemCount - 1) / 100) * 100 - 1;
        if (tailPosition > read.nextPosition) {
          const tail = yield* forwarding.readThread(scope, remote.environmentId, {
            threadId: remote.threadId,
            view: "messages",
            limit: 100,
            maxCharsPerItem: 20_000,
            afterPosition: tailPosition,
          });
          const tailReply = tail.items.findLast(
            (item) => item.type === "assistant_message" && (runId === null || item.runId === runId),
          );
          if (!tail.hasMore && tailReply !== undefined) {
            reply = tailReply;
            break;
          }
        }
      }
      afterPosition = read.nextPosition;
      remainingItems = read.thread.itemCount - afterPosition - 1;
    }
    return { reply, error, run };
  });

  /**
   * The last reply `runId` gave on the task's thread there, which is its
   * result, read whole however long it is. A failed run prefers its error
   * from the activity view over an earlier reply, without taking another run's.
   * Led by a note when its provider reported running another model than it asked for.
   */
  const lastReply = Effect.fn("RemoteDelegation.lastReply")(function* (
    scope: ThreadScope,
    remote: OrchestrationV2RemoteTaskChild & { readonly threadId: ThreadId },
    runId: RunId | null,
    failed = false,
    probeSuccess = true,
  ) {
    const newestFirst = yield* findNewestFirst(scope, remote, runId, failed).pipe(
      Effect.catchIf(PeerForwarding.refusesBeforePosition, () => Effect.undefined),
    );
    const { run, error, ...found } =
      newestFirst ?? (yield* findOldestFirst(scope, remote, runId, failed, probeSuccess));
    const reply = error ?? found.reply;
    const executedModel = run?.executedModel ?? undefined;
    if (reply === undefined) return { text: undefined, executedModel };
    let text = reply.text ?? "";
    // Fork: a quiet reply is no report. A peer that predates normalization stores its marker.
    if (!reply.textTruncated && (text.trim() === "" || isExactNoReplyMarker(text)))
      return { text: undefined, executedModel };
    let textOffset = reply.textTruncated ? (reply.nextTextOffset ?? null) : null;
    while (textOffset !== null) {
      const rest = yield* forwarding.readThread(scope, remote.environmentId, {
        threadId: remote.threadId,
        itemId: reply.itemId,
        textOffset,
        maxCharsPerItem: 20_000,
        runLimit: 1,
      });
      const part = rest.items[0];
      // A rewind can hide the item between reads. Retry the wait before committing a partial reply.
      if (
        part?.itemId !== reply.itemId ||
        part.runId !== reply.runId ||
        part.updatedAt !== reply.updatedAt
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The delegated reply changed while it was being read.",
        });
      }
      text += part.text ?? "";
      textOffset = part.textTruncated ? (part.nextTextOffset ?? null) : null;
    }
    return {
      text: run === undefined ? text : withExecutedModelNote(text, run.model, run.executedModel),
      executedModel,
    };
  });

  /**
   * Why following a task can never succeed, if that is what `error` means.
   * The far side's message already says what was refused and what to do; a
   * link forgotten here only reads as a bad request, so it is named.
   */
  const finalReason = Effect.fn("RemoteDelegation.finalReason")(
    function* (parentThreadId: ThreadId, taskId: NodeId, error: OrchestratorMcpFailure) {
      if (isFinal(error)) return error.message;
      if (error.code !== "invalid_request") return undefined;
      const { subagents } = yield* readTaskRecords(parentThreadId, taskId);
      const environmentId = subagents.find((task) => task.id === taskId)?.remoteChild
        ?.environmentId;
      if (environmentId === undefined) return error.message;
      const link = yield* links.get(environmentId);
      return Option.isSome(link) ? undefined : error.message;
    },
    Effect.orElseSucceed(() => undefined),
  );

  /** A task's thread there that ended without a reply. */
  const noReply = "(The thread in the linked environment ended without a reply.)";

  /**
   * Why a lifecycle task can never be followed again, if it cannot: its thread there was
   * deleted, or the link it launched under is gone or replaced here. Anything else is retried.
   */
  const lostThere = Effect.fn("RemoteDelegation.lostThere")(
    function* (remote: OrchestrationV2RemoteTaskChild, error: OrchestratorMcpFailure) {
      const unknown = "Whether its work finished there is unknown.";
      if (error.code === "thread_not_found")
        return `The task's thread was deleted on ${remote.label}. ${unknown}`;
      const link = yield* links.get(remote.environmentId);
      if (Option.isNone(link)) return `The link to ${remote.label} was removed. ${unknown}`;
      if (link.value.launchIdentity !== remote.launch?.linkIdentity)
        return `The link to ${remote.label} was replaced. ${unknown}`;
      return undefined;
    },
    Effect.orElseSucceed(() => undefined),
  );

  /** One observer per job, with bounded peer requests and durable replay on either restart. */
  const networkSlots = yield* Semaphore.make(8);
  // Jobs with nothing left to do there still watch for later work on their
  // own permits, so however many finish, they never hold back live work.
  const settledSlots = yield* Semaphore.make(8);
  // Stops wait for an answer on permits of their own, so unanswered ones never hold back results.
  const stopSlots = yield* Semaphore.make(8);
  const activeFollowers = new Set<NodeId>();
  const acknowledgedCursors = new Map<NodeId, number>();
  /**
   * Waits for the task's run there to end, completes the task here, and stops it there if it
   * ended here first. A revoked, expired or forgotten link, or a thread or run gone there,
   * fails the task with nothing left to stop; repeated defects here fail it too. Anything else
   * (the other machine asleep, a dropped route) is retried with back-off, and so is completing.
   */
  const follow = (parentThreadId: ThreadId, taskId: NodeId, woken = false): Effect.Effect<void> =>
    Effect.suspend(() => {
      quiet.delete(taskId);
      removeCold(taskId);
      if (activeFollowers.has(taskId)) return Effect.void;
      activeFollowers.add(taskId);
      let defects = 0;
      // Woken by the shared watch, it looks there once before it may rejoin it.
      let mayRetire = !woken;
      let retired: Quiet | undefined;
      const noDefect = Effect.sync(() => {
        defects = 0;
      });
      return Effect.suspend(() => followOnce(parentThreadId, taskId, mayRetire)).pipe(
        Effect.tap((done) =>
          Effect.sync(() => {
            mayRetire = true;
            if (typeof done === "object") retired = done;
          }),
        ),
        Effect.tap(noDefect),
        // `false` means it is still running there: follow again straight away.
        Effect.repeat({ while: (done) => done === false }),
        Effect.catchTags({
          OrchestratorMcpFailure: Effect.fn("OrchestratorMcpFailure")(function* (error) {
            const current = (yield* readTaskRecords(parentThreadId, taskId)).subagents.find(
              (task) => task.id === taskId,
            );
            if (current?.remoteChild?.launch !== undefined) {
              const lost = yield* lostThere(current.remoteChild, error);
              if (lost === undefined) {
                yield* observe(parentThreadId, taskId, {
                  availability: error.code === "invalid_request" ? "unsupported" : "stale",
                });
                return yield* error;
              }
              // Nothing here can reach or stop it there again; an outstanding Stop stays uncertain.
              const stop = current.remoteChild.stop;
              yield* observe(parentThreadId, taskId, {
                availability: "lost",
                ...(stop?.state === "pending" ? { stop: { ...stop, state: "unconfirmed" } } : {}),
              });
              if (current.result === null)
                yield* complete(parentThreadId, taskId, "failed", lost, undefined);
              return;
            }
            const reason = yield* finalReason(parentThreadId, taskId, error);
            if (reason === undefined) return yield* error;
            // Gone there, or no link to reach it by: nothing left to stop there.
            yield* complete(parentThreadId, taskId, "failed", reason, "stopped");
          }),
        }),
        Effect.tapError(() => noDefect),
        Effect.tapDefect(() =>
          Effect.sync(() => {
            defects += 1;
          }),
        ),
        failOnDefect,
        Effect.retry({ schedule: followRetry, while: () => defects < FOLLOW_MAX_DEFECTS }),
        Effect.catch(
          Effect.fn("RemoteDelegation.followGaveUp")(
            function* () {
              const task = (yield* readTaskRecords(parentThreadId, taskId)).subagents.find(
                (candidate) => candidate.id === taskId,
              );
              const remote = task?.remoteChild;
              // A task with its result keeps it; completing it again would owe another stop there.
              if (remote === undefined || task?.result !== null) return;
              const result = `Following the thread ${remote.threadId} in ${remote.label} failed repeatedly, so it may still run there (task_cancel stops it).`;
              yield* complete(parentThreadId, taskId, "failed", result, undefined);
            },
            failOnDefect,
            Effect.retry(followRetry),
          ),
        ),
        Effect.ignoreCause({ log: true }),
        Effect.ensuring(
          Effect.suspend(() => {
            activeFollowers.delete(taskId);
            acknowledgedCursors.delete(taskId);
            if (retired === undefined) touchedAt.delete(taskId);
            return retired === undefined ? Effect.void : retire(retired);
          }),
        ),
      );
    });

  /** A job with nothing left to do there, waiting with its link's other quiet jobs for later work. */
  type Quiet = {
    readonly parentThreadId: ThreadId;
    readonly environmentId: EnvironmentId;
    readonly generation: string;
    readonly pair: PeerReturnPair;
    readonly after: number;
    readonly afterSnapshot: number;
    readonly lastActiveAtMs: number;
  };
  type ColdTask = {
    readonly parentThreadId: ThreadId;
    readonly taskId: NodeId;
    readonly environmentId: EnvironmentId;
    readonly childThreadId: ThreadId;
  };
  const quiet = new Map<NodeId, Quiet>();
  const coldByTaskId = new Map<NodeId, ColdTask>();
  const coldByChild = new Map<string, Set<NodeId>>();
  const touchedAt = new Map<NodeId, number>();
  const childKey = (environmentId: EnvironmentId, childThreadId: ThreadId) =>
    `${environmentId}\n${childThreadId}`;
  const parkCold = (job: Quiet) => {
    const taskId = job.pair.taskId;
    quiet.delete(taskId);
    touchedAt.delete(taskId);
    const key = childKey(job.environmentId, job.pair.childThreadId);
    coldByTaskId.set(taskId, {
      parentThreadId: job.parentThreadId,
      taskId,
      environmentId: job.environmentId,
      childThreadId: job.pair.childThreadId,
    });
    let ids = coldByChild.get(key);
    if (ids === undefined) {
      ids = new Set();
      coldByChild.set(key, ids);
    }
    ids.add(taskId);
  };
  const removeCold = (taskId: NodeId) => {
    const entry = coldByTaskId.get(taskId);
    if (entry === undefined) return;
    coldByTaskId.delete(taskId);
    const key = childKey(entry.environmentId, entry.childThreadId);
    const ids = coldByChild.get(key);
    if (ids !== undefined) {
      ids.delete(taskId);
      if (ids.size === 0) coldByChild.delete(key);
    }
  };
  const lastActivityMsOf = (task: OrchestrationV2Subagent) =>
    Math.max(
      DateTime.toEpochMillis(task.updatedAt),
      task.completedAt === null ? 0 : DateTime.toEpochMillis(task.completedAt),
      touchedAt.get(task.id) ?? 0,
    );
  const isColdQuiet = (lastActiveAtMs: number, nowMs: number) =>
    quietWatchMaxIdleMs > 0 && nowMs - lastActiveAtMs >= quietWatchMaxIdleMs;
  // Link generations whose destination cannot watch quiet jobs keep one follower per job.
  const unwatched = new Set<string>();
  // Each watched link generation's signal that a job joined it.
  const joined = new Map<string, Deferred.Deferred<void>>();
  const watchKey = (job: { readonly environmentId: EnvironmentId; readonly generation: string }) =>
    `${job.environmentId}\n${job.generation}`;
  const quietEntry = (
    parentThreadId: ThreadId,
    task: OrchestrationV2Subagent,
  ): Quiet | undefined => {
    const remote = task.remoteChild;
    if (
      peers.settledTasks === undefined ||
      remote?.launch?.lifecycleVersion !== 1 ||
      remote.threadId === undefined ||
      remote.snapshot === undefined ||
      remote.availability !== "current" ||
      !quietThere(task) ||
      // An undelivered result holds later ones back there, so its follower watches delivery here.
      task.completionDelivery?.state === "pending" ||
      task.completionDelivery?.state === "claimed"
    )
      return undefined;
    const job = {
      parentThreadId,
      environmentId: remote.environmentId,
      generation: remote.launch.linkIdentity,
      pair: pairFor(parentThreadId, task),
      after: remote.cursor ?? 0,
      afterSnapshot: remote.snapshot.sequence,
      lastActiveAtMs: lastActivityMsOf(task),
    };
    return unwatched.has(watchKey(job)) ? undefined : job;
  };
  const readQuietJobs = Effect.fnUntraced(function* (
    parentThreadId: ThreadId,
    subagentIds: ReadonlyArray<NodeId>,
  ) {
    const jobs = new Map<NodeId, Quiet>();
    const records = yield* threads
      .getThreadRecords(parentThreadId, ["subagents"], { subagentIds })
      .pipe(Effect.option);
    if (
      Option.isSome(records) &&
      records.value.thread.deletedAt === null &&
      records.value.thread.archivedAt === null
    ) {
      for (const task of records.value.subagents) {
        const job = quietEntry(parentThreadId, task);
        if (job !== undefined) jobs.set(task.id, job);
      }
    }
    return jobs;
  });
  /** Joins `job` to its link's shared watch at once, starting the watch if none runs. */
  const retire = Effect.fnUntraced(function* (job: Quiet) {
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    if (isColdQuiet(job.lastActiveAtMs, nowMs)) {
      parkCold(job);
      return;
    }
    removeCold(job.pair.taskId);
    quiet.set(job.pair.taskId, job);
    const key = watchKey(job);
    const signal = joined.get(key);
    if (signal !== undefined) {
      yield* Deferred.succeed(signal, undefined);
      return;
    }
    joined.set(key, Deferred.makeUnsafe<void>());
    yield* watchQuiet(key, job.environmentId, job.generation).pipe(Effect.forkIn(followers));
  });
  /**
   * One wait on the destination for all of a link's quiet jobs. A job active there again, or no
   * longer quiet here, goes back to its own follower; cold idle jobs park out of the poll loop
   * until touched; all jobs return to followers if the destination cannot answer (an older peer).
   */
  const watchQuiet = (
    key: string,
    environmentId: EnvironmentId,
    generation: string,
  ): Effect.Effect<void> => {
    const members = () => [...quiet.values()].filter((job) => watchKey(job) === key);
    const handBack = (taskIds: Iterable<NodeId>, woken: boolean) =>
      Effect.forEach(
        taskIds,
        (taskId) => {
          const job = quiet.get(taskId);
          if (job === undefined || watchKey(job) !== key) return Effect.void;
          return follow(job.parentThreadId, taskId, woken).pipe(Effect.forkIn(followers));
        },
        { discard: true },
      );
    let signal = joined.get(key)!;
    const round = Effect.gen(function* () {
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      for (const jobs of Object.values(Arr.groupBy(members(), (job) => job.parentThreadId))) {
        const byId = yield* readQuietJobs(
          jobs[0].parentThreadId,
          jobs.map((job) => job.pair.taskId),
        );
        for (const job of jobs) {
          const current = byId.get(job.pair.taskId);
          if (current === undefined) yield* handBack([job.pair.taskId], false);
          else if (isColdQuiet(current.lastActiveAtMs, nowMs)) parkCold(current);
          else quiet.set(job.pair.taskId, current);
        }
      }
      signal = Deferred.makeUnsafe<void>();
      joined.set(key, signal);
      const watched = members();
      if (watched.length === 0) return false;
      const chunks = Arr.chunksOf(watched, 256);
      const pollChunks =
        chunks.length === 1
          ? peers.settledTasks!(
              environmentId,
              generation,
              chunks[0]!.map(({ pair, after, afterSnapshot }) => ({ pair, after, afterSnapshot })),
            )
          : Effect.gen(function* () {
              // When >256 quiet jobs share a link, short-circuit only on a chunk that finds active work
              // so an empty shorter chunk cannot cancel the longer chunk mid-wait.
              const activeFound = yield* Deferred.make<{
                readonly active: ReadonlyArray<NodeId>;
              }>();
              const runChunk = (chunk: ReadonlyArray<Quiet>) =>
                peers.settledTasks!(
                  environmentId,
                  generation,
                  chunk.map(({ pair, after, afterSnapshot }) => ({ pair, after, afterSnapshot })),
                ).pipe(
                  Effect.tap((res) =>
                    res.active.length > 0 ? Deferred.succeed(activeFound, res) : Effect.void,
                  ),
                );
              const all = Effect.forEach(chunks, runChunk, { concurrency: "unbounded" }).pipe(
                Effect.map((results) => ({
                  active: results.flatMap((res) => res.active),
                })),
              );
              return yield* Effect.raceFirst(all, Deferred.await(activeFound));
            });
      const answer = yield* pollChunks.pipe(
        Effect.retry({
          schedule: followRetry,
          while: (error) => error.code === "orchestration_error",
        }),
        Effect.raceFirst(Deferred.await(signal).pipe(Effect.as(undefined))),
        Effect.result,
      );
      if (answer._tag === "Failure") {
        unwatched.add(key);
        return false;
      }
      if (answer.success !== undefined) yield* handBack(answer.success.active, true);
      return true;
    });
    return round.pipe(
      Effect.repeat({ while: (more) => more }),
      Effect.ignoreCause({ log: true }),
      Effect.ensuring(
        Effect.suspend(() => {
          if (joined.get(key) === signal) joined.delete(key);
          return handBack(
            members().map((job) => job.pair.taskId),
            false,
          );
        }),
      ),
    );
  };

  const lifecycleIn =
    (
      slots: Semaphore.Semaphore,
    ): NonNullable<PeerMcpClient.PeerMcpClient["Service"]["taskLifecycle"]> =>
    (environmentId, generation, input) =>
      peers.taskLifecycle === undefined
        ? Effect.fail(
            new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Delegated lifecycle v1 is unsupported by this transport.",
            }),
          )
        : peers.taskLifecycle(environmentId, generation, input).pipe(
            slots.withPermits(1),
            Effect.filterOrFail(
              (result) => result.type !== "pair_gone",
              (result) =>
                // Deleted there is final; archived there may be reopened, so it is retried.
                result.type === "pair_gone" && result.reason === "deleted"
                  ? new OrchestratorMcpFailure({
                      code: "thread_not_found",
                      message: "The task's thread there was deleted.",
                    })
                  : new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: "The task's thread there is archived.",
                    }),
            ),
          );
  const lifecycle = lifecycleIn(networkSlots);
  const pairFor = (parentThreadId: ThreadId, task: OrchestrationV2Subagent): PeerReturnPair => ({
    parentEnvironmentId: hereId,
    parentThreadId,
    taskId: task.id,
    childEnvironmentId: task.remoteChild!.environmentId,
    childThreadId: task.remoteChild!.threadId!,
    childRunId: null,
  });
  const observe = Effect.fn("RemoteDelegation.observe")(function* (
    parentThreadId: ThreadId,
    taskId: NodeId,
    update: {
      observation?: PeerTaskObservation;
      availability?: "current" | "stale" | "unsupported" | "lost";
      stop?: typeof PeerTaskStop.Type;
      cancel?: true;
      recovery?: true;
      stopResult?: { readonly status: "cancelled" | "interrupted"; readonly result: string };
    },
  ) {
    const attempt = yield* random.uuidV4();
    yield* threads
      .dispatch({
        type: "delegated_task.remote.observe",
        commandId: CommandId.make(`remote-observation:${taskId}:${attempt}`),
        parentThreadId,
        taskId,
        ...update,
      })
      .pipe(
        Effect.mapError(
          () =>
            // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "Unable to persist the delegated lifecycle observation.",
            }),
        ),
      );
  });
  const reread = (parentThreadId: ThreadId, task: OrchestrationV2Subagent) =>
    readTaskRecords(parentThreadId, task.id).pipe(
      Effect.map(
        ({ subagents }) =>
          subagents.find(
            (candidate) => candidate.id === task.id && candidate.remoteChild !== undefined,
          ) ?? task,
      ),
    );
  // One Stop attempt per task at a time, whether a cancel waits on it or its follower sends it.
  const stopLocks = yield* KeyedLock.make<NodeId>();
  // Tasks whose follower has an attempt running, so its later looks do not queue more.
  const stopsInFlight = new Set<NodeId>();
  /**
   * Sends the task's current Stop when it is still owed and records the destination's answer:
   * accepted, refused while the thread keeps running there, or unconfirmed.
   */
  const stopAttempt = Effect.fn("RemoteDelegation.stopAttempt")(
    function* (parentThreadId: ThreadId, taskId: NodeId) {
      const records = yield* readTaskRecords(parentThreadId, taskId);
      const task = records.subagents.find((candidate) => candidate.id === taskId);
      const remote = task?.remoteChild;
      const stop = remote?.stop;
      // A retired parent sends nothing; reopening an archived one gives its follower the Stop back.
      if (
        records.thread.deletedAt !== null ||
        records.thread.archivedAt !== null ||
        task === undefined ||
        remote?.threadId === undefined ||
        remote.launch === undefined ||
        stop === undefined ||
        remote.availability === "lost" ||
        !stopOwed(remote)
      )
        return;
      const negotiation = yield* requireLifecycle(
        remote.environmentId,
        remote.launch.linkIdentity,
      ).pipe(Effect.result);
      if (negotiation._tag === "Failure") {
        yield* observe(parentThreadId, taskId, {
          stop: { ...stop, state: "unconfirmed" },
          availability: negotiation.failure.code === "invalid_request" ? "unsupported" : "stale",
        });
        return yield* negotiation.failure;
      }
      const answer = yield* lifecycleIn(stopSlots)(
        remote.environmentId,
        remote.launch.linkIdentity,
        {
          pair: pairFor(parentThreadId, task),
          operation: {
            type: "stop",
            requestId: stop.requestId,
            ...(stop.reason === undefined ? {} : { reason: stop.reason }),
          },
        },
      ).pipe(
        // A retained link client can outlive the parent runtime that owns the Stop.
        Effect.provideService(ThreadManagement.ThreadManagementService, threads),
        Effect.result,
      );
      if (answer._tag === "Success" && answer.success.type === "stop") {
        yield* observe(parentThreadId, taskId, {
          stop: { ...stop, state: "acknowledged", destinationCommandId: answer.success.commandId },
        });
        return;
      }
      if (answer._tag === "Success" && answer.success.type === "stop_refused") {
        yield* observe(parentThreadId, taskId, {
          stop: { ...stop, state: "refused", refusal: answer.success.reason },
        });
        return;
      }
      yield* observe(parentThreadId, taskId, { stop: { ...stop, state: "unconfirmed" } });
      return yield* answer._tag === "Failure"
        ? answer.failure
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The destination did not return its Stop receipt.",
          });
    },
    (effect, _parentThreadId, taskId) => stopLocks.withLock(taskId, effect),
  );
  /**
   * I5: records the current cancel intent's own Stop, with the intent's reason, when that Stop was
   * never recorded and no unresolved Stop is current. The dispatch rechecks all of it under the
   * parent's lock, and only this recovery records a Stop a Run group cancel admitted.
   */
  const recoverIntent = Effect.fn("RemoteDelegation.recoverIntent")(function* (
    parentThreadId: ThreadId,
    task: OrchestrationV2Subagent,
  ) {
    const remote = task.remoteChild;
    const intent = remote?.cancelIntent;
    if (
      remote === undefined ||
      intent === undefined ||
      remote.stop?.requestId === intent.requestId ||
      (remote.stop !== undefined && stopOwed(remote))
    )
      return false;
    yield* observe(parentThreadId, task.id, {
      stop: {
        requestId: intent.requestId,
        state: "pending",
        ...(intent.reason === undefined ? {} : { reason: intent.reason }),
      },
      cancel: true,
      recovery: true,
    });
    return true;
  });

  const modernFollow = Effect.fn("RemoteDelegation.modernFollow")(
    function* (
      parentThreadId: ThreadId,
      task: OrchestrationV2Subagent,
      scope: ThreadScope,
      afterSequence: number,
      mayRetire: boolean,
    ) {
      let remote = task.remoteChild!;
      const launch = remote.launch!;
      if (remote.stop?.state === "not_started" && remote.cancelIntent === undefined) return true;
      if ((remote.cursor ?? 0) > (acknowledgedCursors.get(task.id) ?? 0)) {
        const ack = yield* lifecycle(remote.environmentId, launch.linkIdentity, {
          pair: pairFor(parentThreadId, task),
          operation: { type: "acknowledge", through: remote.cursor! },
        });
        if (ack.type !== "acknowledged" || ack.through !== remote.cursor)
          return yield* new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The destination did not acknowledge the accepted cursor.",
          });
        acknowledgedCursors.set(task.id, remote.cursor!);
      }
      if (yield* recoverIntent(parentThreadId, task)) {
        task = yield* reread(parentThreadId, task);
        remote = task.remoteChild!;
      }
      if (stopOwed(remote) && !stopsInFlight.has(task.id)) {
        // Observation never waits on the Stop: its answer is recorded, and wakes this follower,
        // whenever it comes. A failed attempt is retried on the follower's backoff until the Stop
        // is answered or no longer owed.
        stopsInFlight.add(task.id);
        yield* stopAttempt(parentThreadId, task.id).pipe(
          Effect.tapError((error) => Effect.logDebug("A remote Stop attempt failed", error)),
          Effect.retry({ schedule: followRetry }),
          Effect.ignore,
          Effect.ensuring(Effect.sync(() => stopsInFlight.delete(task.id))),
          Effect.forkIn(followers),
        );
      }
      const backpressured =
        task.result !== null &&
        (task.completionDelivery?.state === "pending" ||
          task.completionDelivery?.state === "claimed");
      const retiring = mayRetire ? quietEntry(parentThreadId, task) : undefined;
      if (retiring !== undefined) return retiring;
      const watch = lifecycleIn(quietThere(task) ? settledSlots : networkSlots);
      const stopObservation =
        remote.stop?.destinationCommandId === undefined
          ? {}
          : {
              stopCommandId: remote.stop.destinationCommandId,
              ...(remote.snapshot?.stopExecution?.commandId === remote.stop.destinationCommandId
                ? { afterStopExecution: remote.snapshot.stopExecution.state }
                : {}),
            };
      const sourceChanged = threads
        .streamStoredEventsFrom({ threadId: parentThreadId, afterSequence })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "subagent.updated" &&
              stored.event.payload.id === task.id &&
              (stored.event.payload.remoteChild?.stop?.state === "pending" ||
                stored.event.payload.remoteChild?.stop?.state !== remote.stop?.state ||
                stored.event.payload.remoteChild?.stop?.requestId !== remote.stop?.requestId ||
                stored.event.payload.remoteChild?.cancelIntent?.requestId !==
                  remote.cancelIntent?.requestId ||
                (backpressured &&
                  stored.event.payload.completionDelivery?.state !==
                    task.completionDelivery?.state)),
          ),
          Stream.runHead,
          Effect.as(false as const),
        );
      const response = yield* watch(remote.environmentId, launch.linkIdentity, {
        pair: pairFor(parentThreadId, task),
        operation: backpressured
          ? {
              type: "snapshot",
              after: remote.snapshot?.sequence ?? 0,
              wait: true,
              ...stopObservation,
            }
          : {
              type: "observe",
              hasOriginalResult: task.result !== null,
              ...stopObservation,
              after: remote.cursor ?? 0,
              afterSnapshot: remote.snapshot?.sequence ?? 0,
              wait: true,
            },
      }).pipe(Effect.raceFirst(sourceChanged));
      if (response === false) return false;
      if (response.type !== "observation" && response.type !== "snapshot")
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The destination returned an incompatible lifecycle receipt.",
        });
      let observation: PeerTaskObservation =
        response.type === "observation"
          ? response.observation
          : { cursor: remote.cursor ?? 0, snapshot: response.snapshot };
      if (observation.result?.truncated === true) {
        const result = observation.result;
        let text = result.text;
        let textOffset: number | null = text.length;
        while (textOffset !== null) {
          const page: PeerTaskLifecycleResult | false = yield* lifecycle(
            remote.environmentId,
            launch.linkIdentity,
            {
              pair: pairFor(parentThreadId, task),
              operation: {
                type: "resultText",
                eventId: result.eventId,
                runId: result.runId,
                sequence: result.sequence,
                textOffset,
              },
            },
          ).pipe(Effect.raceFirst(sourceChanged));
          if (page === false) return false;
          if (
            page.type !== "resultText" ||
            (page.nextTextOffset !== null && page.nextTextOffset <= textOffset)
          )
            return yield* new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "The destination returned an invalid result continuation.",
            });
          text += page.text;
          textOffset = page.nextTextOffset;
        }
        observation = { ...observation, result: { ...result, text, truncated: false } };
      }
      // Fork: a peer that predates no-reply normalization reports a quiet run as its marker.
      if (observation.result !== undefined && isExactNoReplyMarker(observation.result.text)) {
        observation = { ...observation, result: { ...observation.result, text: noReply } };
      }
      if (observation.result !== undefined) {
        yield* threads
          .dispatch({
            type: "delegated_task.remote.complete",
            commandId: CommandId.make(
              `remote-result:${task.id}:${observation.result.eventId}:${yield* random.uuidV4()}`,
            ),
            parentThreadId,
            taskId: task.id,
            status: observation.result.status,
            result: observation.result.text,
            remoteResultRunId: observation.result.runId,
            observation,
          })
          .pipe(
            Effect.mapError(
              () =>
                // oxlint-disable-next-line t3code/require-error-cause -- MCP wire failure with no cause field; the agent sees only this message
                new OrchestratorMcpFailure({
                  code: "orchestration_error",
                  message: "Unable to commit the remote result and its delivery.",
                }),
            ),
          );
      } else if (
        observation.cursor !== remote.cursor ||
        remote.snapshot === undefined ||
        snapshotWithoutTime(observation.snapshot) !== snapshotWithoutTime(remote.snapshot) ||
        remote.availability !== "current"
      ) {
        yield* observe(parentThreadId, task.id, { observation, availability: "current" });
      }
      const accepted = (yield* readTaskRecords(parentThreadId, task.id)).subagents.find(
        (candidate) => candidate.id === task.id,
      );
      const stop = accepted?.remoteChild?.stop;
      if (
        stop?.state === "acknowledged" &&
        stop.destinationCommandId !== undefined &&
        accepted?.remoteChild?.snapshot?.stopExecution?.commandId === stop.destinationCommandId &&
        accepted.remoteChild.snapshot.stopExecution.state === "failed"
      )
        yield* observe(parentThreadId, task.id, { stop: { ...stop, state: "unconfirmed" } });
      if (
        stop?.state === "acknowledged" &&
        accepted?.remoteChild?.snapshot?.executionSettled &&
        stop.destinationCommandId !== undefined &&
        accepted.remoteChild.snapshot.stopExecution?.commandId === stop.destinationCommandId &&
        accepted.remoteChild.snapshot.stopExecution.state === "settled"
      ) {
        yield* observe(parentThreadId, task.id, { stop: { ...stop, state: "confirmed" } });
      }
      return false;
    },
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to follow the delegated job.",
          }),
    ),
  );
  /** Whether a Run group cancel admitted this Stop identity, and how its latest intent ended. */
  const cancelAdmission = Effect.fn("RemoteDelegation.cancelAdmission")(function* (
    parentThreadId: ThreadId,
    taskId: NodeId,
    requestId: string,
  ) {
    const rows = yield* sql<{
      first_stop: string | null;
      outcome: string | null;
    }>`SELECT (SELECT COALESCE(json_extract(payload_json,'$.remoteChild.stop.requestId'),'') FROM ${threadEvents} AND stream_id=${parentThreadId} AND event_type='subagent.updated' AND json_extract(payload_json,'$.id')=${taskId} AND (json_extract(payload_json,'$.remoteChild.stop.requestId')=${requestId} OR json_extract(payload_json,'$.remoteChild.cancelIntent.requestId')=${requestId}) ORDER BY sequence LIMIT 1) AS first_stop,(SELECT json_extract(payload_json,'$.remoteChild.cancelResolution.outcome') FROM ${threadEvents} AND stream_id=${parentThreadId} AND event_type='subagent.updated' AND json_extract(payload_json,'$.id')=${taskId} AND json_extract(payload_json,'$.remoteChild.cancelResolution.requestId')=${requestId} ORDER BY sequence DESC LIMIT 1) AS outcome`;
    const row = rows[0];
    return {
      admittedByGroup: row?.first_stop != null && row.first_stop !== requestId,
      outcome: row?.outcome ?? undefined,
    };
  });
  const requestStop: RemoteDelegation["Service"]["requestStop"] = Effect.fn(
    "RemoteDelegation.requestStop",
  )(
    function* (parentThreadId, taskId, requestId, reason) {
      const parent = yield* readTaskRecords(parentThreadId, taskId);
      if (parent.thread.deletedAt !== null || parent.thread.archivedAt !== null)
        return yield* new OrchestratorMcpFailure({
          code: "task_not_found",
          message: "The delegated relationship was retired.",
        });
      const task = parent.subagents.find(
        (task) => task.id === taskId && task.origin === "app_owned",
      );
      if (task?.remoteChild?.launch === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "task_not_found",
          message: "This delegated job has no verified remote stop target.",
        });
      // A cancel is an obligation, not a result: it takes effect when the destination accepts.
      yield* observe(parentThreadId, taskId, {
        stop: { requestId, state: "pending", ...(reason === undefined ? {} : { reason }) },
        cancel: true,
      });
      yield* follow(parentThreadId, taskId).pipe(Effect.forkIn(followers));
      // The answer waits briefly for the destination; the attempt itself outlives the wait. A
      // cancel a Run group cancel admitted is recorded by recovery, raced here with the follower.
      const attempt = yield* reread(parentThreadId, task).pipe(
        Effect.flatMap((current) => recoverIntent(parentThreadId, current)),
        Effect.andThen(stopAttempt(parentThreadId, taskId)),
        Effect.ignore,
        Effect.forkIn(followers),
      );
      yield* Fiber.await(attempt).pipe(Effect.timeoutOption(INLINE_STOP_WAIT));
      const current = (yield* readTaskRecords(parentThreadId, taskId)).subagents.find(
        (candidate) => candidate.id === taskId,
      )?.remoteChild?.stop;
      if (current?.requestId === requestId) {
        if (current.state === "refused")
          return yield* stopRefused(current.refusal, task.remoteChild.label);
        return { taskId, status: "cancel_requested", stopState: current.state } as const;
      }
      const admission = yield* cancelAdmission(parentThreadId, taskId, requestId);
      // A replaced request keeps answering as it did, without its later Stop's state. One a group
      // cancel admitted answers from how its intent ended.
      if (admission.admittedByGroup && admission.outcome === "refused")
        return yield* stopRefused(
          current?.state === "refused" ? current.refusal : undefined,
          task.remoteChild.label,
        );
      return {
        taskId,
        status: "cancel_requested",
        stopState:
          admission.admittedByGroup && admission.outcome !== undefined
            ? (current?.state ?? "pending")
            : "pending",
      } as const;
    },
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to record the remote stop request.",
          }),
    ),
  );
  const view: RemoteDelegation["Service"]["view"] = Effect.fn("RemoteDelegation.view")(
    function* (parentThreadId, taskId, after, textOffset, resource) {
      const parent = yield* readTaskRecords(parentThreadId, taskId);
      if (parent.thread.deletedAt !== null || parent.thread.archivedAt !== null)
        return yield* new OrchestratorMcpFailure({
          code: "task_not_found",
          message: "The delegated relationship was retired.",
        });
      const task = parent.subagents.find(
        (task) => task.id === taskId && task.origin === "app_owned",
      );
      if (task?.remoteChild?.threadId === undefined || task.remoteChild.launch === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "task_not_found",
          message: "This delegated job has no verified remote address.",
        });
      if (coldByTaskId.has(taskId)) yield* wakeTask(parentThreadId, taskId);
      const result = yield* lifecycle(
        task.remoteChild.environmentId,
        task.remoteChild.launch.linkIdentity,
        {
          pair: pairFor(parentThreadId, task),
          operation: {
            type: "view",
            after,
            ...(textOffset === undefined ? {} : { textOffset }),
            ...(resource === undefined ? {} : { resource }),
          },
        },
      );
      if (result.type !== "view")
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The remote lifecycle view is unavailable.",
        });
      return result.view;
    },
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to read the remote lifecycle view.",
          }),
    ),
  );

  /**
   * One wait on the task's thread there; true once the task here is done.
   * A task completed here first (cancelled, or its parent stopped) is
   * stopped there, and done once that stop is recorded here.
   */
  const followOnce = Effect.fn("RemoteDelegation.followOnce")(function* (
    parentThreadId: ThreadId,
    taskId: NodeId,
    mayRetire: boolean,
  ) {
    // A loss is final once recorded, even if a restart cut it off before the task's end.
    let sequence = yield* threads.getThreadEventSequence(parentThreadId);
    let records = yield* readTaskRecords(parentThreadId, taskId);
    const known = records.subagents.find((candidate) => candidate.id === taskId);
    if (known?.remoteChild?.availability === "lost") {
      if (known.result === null)
        yield* complete(
          parentThreadId,
          taskId,
          "failed",
          `${known.remoteChild.label} can no longer be reached for this task. Whether its work finished there is unknown.`,
          undefined,
        );
      return true;
    }
    if (known?.remoteChild !== undefined && known.remoteChild.threadId === undefined) {
      yield* launchPending(parentThreadId, taskId);
      sequence = yield* threads.getThreadEventSequence(parentThreadId);
      records = yield* readTaskRecords(parentThreadId, taskId);
    }
    const task = records.subagents.find((candidate) => candidate.id === taskId);
    if (task?.remoteChild === undefined || records.thread.deletedAt != null) return true;
    if (records.thread.archivedAt != null) {
      // Archived parents observe nothing there until reopened or deleted.
      yield* threads
        .streamStoredEventsFrom({ threadId: parentThreadId, afterSequence: sequence })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "thread.unarchived" || stored.event.type === "thread.deleted",
          ),
          Stream.runHead,
        );
      return false;
    }
    if (task.remoteChild.threadId === undefined) return task.result !== null;
    const remote = { ...task.remoteChild, threadId: task.remoteChild.threadId };
    const scope = followScope(
      { threadId: parentThreadId, providerInstanceId: records.thread.providerInstanceId },
      remote,
    );
    if (remote.launch?.lifecycleVersion === 1)
      return yield* modernFollow(parentThreadId, task, scope, sequence, mayRetire);
    // Imported remote launches retain their original read/wait behavior. A new
    // explicit Stop may use pair control only after the actual peer negotiates it.
    if (remote.launch !== undefined && remote.stop !== undefined) {
      const support = yield* requireLifecycle(
        remote.environmentId,
        remote.launch.linkIdentity,
      ).pipe(Effect.result);
      if (support._tag === "Success")
        return yield* modernFollow(parentThreadId, task, scope, sequence, mayRetire);
      yield* observe(parentThreadId, task.id, {
        stop: { ...remote.stop, state: "unconfirmed" },
        availability: support.failure.code === "invalid_request" ? "unsupported" : "stale",
      });
      if (support.failure.code !== "invalid_request") return yield* support.failure;
      return true;
    }

    if (task.result !== null) {
      if (
        (task.status === "cancelled" || task.status === "interrupted") &&
        remote.stoppedThere !== true
      ) {
        const requestId = remote.stop?.requestId ?? `legacy-stop:${task.id}`;
        if (remote.stop === undefined)
          yield* observe(parentThreadId, task.id, { stop: { requestId, state: "pending" } });
        yield* observe(parentThreadId, task.id, {
          stop: { requestId, state: "unconfirmed" },
          availability: "unsupported",
        });
      }
      return true;
    }
    const endedHere = threads
      .streamStoredEventsFrom({
        threadId: parentThreadId,
        afterSequence: sequence,
        eventType: "subagent.updated",
      })
      .pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "subagent.updated" &&
            stored.event.payload.id === taskId &&
            stored.event.payload.result !== null,
        ),
        Stream.runHead,
        Effect.flatMap((ended) =>
          Option.isSome(ended) ? Effect.succeed({ endedHere: true } as const) : Effect.never,
        ),
      );
    const pending = task.status === "pending";
    const waited = yield* forwarding
      .waitForThread(scope, remote.environmentId, {
        threadId: remote.threadId,
        ...(remote.runId === undefined ? {} : { runId: remote.runId }),
        // A wait there ends only with the run, so a queued one is looked at again soon to see it start.
        timeoutMs: pending ? PENDING_WAIT_MS : FOLLOW_WAIT_MS,
        untilDelegatedWorkSettled: true,
      })
      .pipe(Effect.raceFirst(endedHere));
    // The next look reads the result and stops it there.
    if ("endedHere" in waited) return false;
    if (waited.timedOut) {
      if (pending && waited.status !== "queued") {
        yield* threads
          .dispatch({
            type: "delegated_task.remote.start",
            commandId: CommandId.make(`command:remote-task-start:${taskId}`),
            parentThreadId,
            taskId,
          })
          .pipe(
            // A result or a cancel recorded meanwhile ended it here first.
            Effect.catch((error) =>
              readTaskRecords(parentThreadId, taskId).pipe(
                Effect.flatMap(({ subagents }) =>
                  subagents.find((candidate) => candidate.id === taskId)?.status !== "pending"
                    ? Effect.void
                    : Effect.fail(error),
                ),
              ),
            ),
          );
      }
      return false;
    }
    // A task recorded without its run waits on the thread's latest; a
    // thread there with none has nothing left to wait for.
    if (waited.runId === null) {
      const reply = yield* lastReply(scope, remote, null);
      yield* complete(
        parentThreadId,
        taskId,
        reply.text === undefined ? "failed" : "completed",
        reply.text ?? "The thread in the linked environment has no run to follow.",
        "ran-out",
      );
      return yield* settled(parentThreadId, taskId);
    }
    if (!isTerminal(waited.status)) return false;
    // A peer without `runScopedThreadWait` names the thread's latest answer, which may be another
    // open follow-up's run or its restart, and no run id here names a restart. While another task
    // shares the thread, this task's answer is then its own run's latest restart, the one waited on.
    const sharedThread =
      waited.resultRun !== undefined &&
      waited.resultRun.runId !== waited.runId &&
      (yield* threads.getThreadRecords(parentThreadId, ["subagents"]).pipe(
        Effect.map(({ subagents }) => {
          const recordedAt = subagents.find((task) => task.id === taskId)?.startedAt ?? null;
          return subagents.some(
            (other) =>
              other.id !== taskId &&
              other.remoteChild?.environmentId === remote.environmentId &&
              other.remoteChild.threadId === remote.threadId &&
              // One that settled before this was recorded ran before it there.
              (recordedAt === null ||
                other.completedAt === null ||
                DateTime.isGreaterThan(other.completedAt, recordedAt)),
          );
        }),
      )) &&
      // A lookup that fails is retried with the wait rather than read as an older peer.
      !(yield* links
        .resolve(remote.environmentId)
        .pipe(Effect.map((peer) => peer.capabilities.runScopedThreadWait === true)));
    const resultRun =
      waited.resultRun !== undefined && !sharedThread
        ? waited.resultRun
        : { runId: waited.runId, status: waited.status };
    // Promoting queued sends can give several tasks one answer. Serialize only that answer
    // through the first commit so late followers (including after restart) can reuse it.
    const { environmentId, threadId } = remote;
    const { runId, status } = resultRun;
    yield* resultLocks.withLock(
      canonicalJsonDigest([parentThreadId, environmentId, threadId, runId]),
      Effect.gen(function* () {
        const {
          subagents: [owner],
        } = yield* projections.getThreadRecords(parentThreadId, ["subagents"], {
          subagentRemoteResult: { environmentId, threadId, runId },
        });
        const reply =
          owner?.result == null
            ? yield* lastReply(scope, remote, runId, status === "failed", status === "completed")
            : { text: owner.result, executedModel: owner.executedModel };
        yield* complete(
          parentThreadId,
          taskId,
          terminalStatus(status),
          reply.text ?? noReply,
          "ran-out",
          undefined,
          { runId, executedModel: reply.executedModel },
        );
      }),
    );
    return yield* settled(parentThreadId, taskId);
  });

  /**
   * Whether the task is done here after the follower reported its run ran
   * out there. A cancel or Stop that landed while the reply was read keeps
   * its result, and still owes a stop there for what may follow the run;
   * the next look sends it.
   */
  const settled = (parentThreadId: ThreadId, taskId: NodeId) =>
    readTaskRecords(parentThreadId, taskId).pipe(
      Effect.map(
        ({ subagents }) =>
          subagents.find((task) => task.id === taskId)?.remoteChild?.stoppedThere === true,
      ),
    );

  const cancel: RemoteDelegation["Service"]["cancel"] = Effect.fn("RemoteDelegation.cancel")(
    function* (scope, task, input) {
      const remote = task.remoteChild;
      if (remote === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "task_not_found",
          message: `Delegated task ${task.id} is not remote.`,
        });
      }
      const { reason } = input;
      if (remote.launch !== undefined) {
        const key = cancelRequestId(
          scope.requestNamespace,
          input.clientRequestId ?? (yield* random.uuidV4()),
        );
        return yield* requestStop(task.threadId, task.id, key, reason);
      }
      // Imported records cannot identify a replacement grant. Retain their
      // first result, dispose wakes and expose the unresolved Stop without a remote effect.
      const requestId = `legacy-cancel:${input.clientRequestId ?? (yield* random.uuidV4())}`;
      const result = `${reason === undefined ? "Cancelled." : `Cancelled: ${reason}`} The legacy task has no recorded link generation; its destination Stop is unconfirmed.`;
      yield* observe(task.threadId, task.id, {
        stop: { requestId, state: "pending", ...(reason === undefined ? {} : { reason }) },
        stopResult: { status: "cancelled", result },
      });
      yield* observe(task.threadId, task.id, {
        stop: { requestId, state: "unconfirmed", ...(reason === undefined ? {} : { reason }) },
        availability: "unsupported",
      });
      return {
        taskId: task.id,
        status: task.result === null ? "cancel_requested" : terminalStatus(task.status),
        stopState: "unconfirmed",
      } as const;
    },
    Effect.mapError((error) =>
      error._tag === "OrchestratorMcpFailure"
        ? error
        : new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "Unable to record the delegated stop obligation.",
          }),
    ),
  );

  const runStatus = Effect.fn("RemoteDelegation.runStatus")(
    function* (scope: ThreadScope, task: OrchestrationV2Subagent) {
      const remote = task.remoteChild;
      if (remote?.runId === undefined || remote.threadId === undefined) return null;
      const read = yield* forwarding.readThread(
        followScope(scope.thread, remote),
        remote.environmentId,
        { threadId: remote.threadId, limit: 1, runLimit: 50 },
      );
      return read.recentRuns.find((run) => run.runId === remote.runId) ?? null;
    },
    Effect.orElseSucceed(() => null),
  );

  /** This environment itself, so a recovery is held to the link's access and no thread's modes. */
  const recoveryScope: McpInvocationContext.McpInvocationScope = {
    environmentId: hereId,
    requestNamespace: "delegation-recovery",
    thread: undefined,
    client: { sessionId: "delegation-recovery", label: "T3 Code", access: "full-access" },
    capabilities: new Set(["orchestration"]),
    issuedAt: 0,
  };

  /** Without a `scope`, this server's own recovery, which no caller's limits hold. */
  const claimsHere = Effect.fn("RemoteDelegation.delegationClaims")(function* (
    { parentEnvironmentId, release }: OrchestratorMcpDelegationClaimsInput,
    scope?: McpInvocationContext.McpInvocationScope,
  ) {
    const limits = scope && McpInvocationContext.clientModeCeiling(scope.client);
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const claims: Array<OrchestratorMcpDelegationClaim> = [];
    const recentClaims: Array<OrchestratorMcpDelegationClaim> = [];
    const claimed = yield* projections
      .listThreadsDelegatedFrom(parentEnvironmentId)
      .pipe(Effect.mapError(unavailable));
    for (const thread of claimed) {
      if (thread.delegatedFrom == null || !hasReleasableDelegationClaim(thread)) continue;
      const claim = { threadId: thread.id, parentThreadId: thread.delegatedFrom.threadId };
      if (
        release !== undefined &&
        !release.some(
          (asked) =>
            asked.threadId === claim.threadId && asked.parentThreadId === claim.parentThreadId,
        )
      )
        continue;
      if (
        scope !== undefined &&
        limits !== undefined &&
        !(yield* Effect.isSuccess(
          assertSameLink({ scope, caller: undefined }, thread).pipe(
            Effect.andThen(assertTargetWithinLimits(limits, thread, scope.client)),
          ),
        ))
      )
        continue;
      if (now - DateTime.toEpochMillis(thread.createdAt) < CLAIM_MIN_AGE_MS) {
        if (release === undefined) recentClaims.push(claim);
        continue;
      }
      if (release !== undefined) {
        const released = yield* threads
          .dispatch({
            type: "thread.delegated-from.release",
            commandId: CommandId.make(`command:delegation-recovery:${yield* random.uuidV4()}`),
            environmentId: parentEnvironmentId,
            ...claim,
            sameEnvironment: parentEnvironmentId === hereId,
          })
          .pipe(Effect.provideService(DispatchModeLimit, limits), Effect.mapError(unavailable));
        if (released.storedEvents.length === 0) continue;
      }
      claims.push(claim);
    }
    return { claims, recentClaims };
  });
  const delegationClaims: RemoteDelegation["Service"]["delegationClaims"] = (scope, input) =>
    claimsHere(input, scope);

  /**
   * Before agents were kept from setting `delegatedFrom`, a launch could claim a parent that has
   * no task for it, which hid the thread. Releases such claims in `environmentId`, once. False
   * when it has to look again later.
   */
  const recoverClaimsIn = Effect.fn("RemoteDelegation.recoverClaimsIn")(function* (
    environmentId: EnvironmentId,
  ) {
    if (yield* projections.hasRecoveredDelegationClaims(environmentId)) return true;
    const local = environmentId === hereId;
    if (!local) {
      const link = yield* links.get(environmentId);
      if (Option.isNone(link) || link.value.access === "read-only") return false;
      // An older peer has neither the tool nor a way to answer it without renewing the link.
      const peer = yield* links.resolve(environmentId);
      if (peer.capabilities.delegationClaims !== true) return false;
    }
    const call = (release?: ReadonlyArray<OrchestratorMcpDelegationClaim>) => {
      const input = {
        parentEnvironmentId: hereId,
        ...(release === undefined ? {} : { release }),
      };
      return local
        ? claimsHere(input)
        : forwarding
            .call(recoveryScope, RemoteDelegationClaimsTool, environmentId, input)
            // Nobody used the link for this, so an idle one still expires on time.
            .pipe(Effect.provideService(PeerMcpClient.KeepLinkExpiry, true));
    };
    // Listed before the records are read, so a task recorded meanwhile keeps its thread.
    const { claims, recentClaims } = yield* call();
    const recent = new Set(recentClaims.map((claim) => claim.threadId));
    const unrecorded: Array<OrchestratorMcpDelegationClaim> = [];
    let deferred = false;
    for (const [parentThreadId, claimed] of Map.groupBy(
      [...claims, ...recentClaims],
      (claim) => claim.parentThreadId,
    )) {
      const recorded = yield* projections.findRecordedRemoteChildren(
        parentThreadId,
        claimed.map((claim) => claim.threadId),
      );
      if (recorded === null) continue;
      for (const claim of claimed) {
        if (recorded.has(claim.threadId)) continue;
        if (recent.has(claim.threadId)) deferred = true;
        else unrecorded.push(claim);
      }
    }
    let released = 0;
    for (const batch of Arr.chunksOf(unrecorded, MAX_DELEGATION_CLAIMS_RELEASED)) {
      released += (yield* call(batch)).claims.length;
    }
    if (released > 0) {
      yield* Effect.logInfo("Released threads whose claimed parent had no task for them", {
        environmentId,
        released,
      });
    }
    if (deferred) return false;
    yield* projections.markDelegationClaimsRecovered(environmentId);
    return true;
  });

  const retryRecoveryLater = <E>(effect: Effect.Effect<boolean, E>) =>
    effect.pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logDebug("Delegation claim recovery will retry later", { cause }).pipe(
              Effect.as(false),
            ),
      ),
    );

  const recoverClaims = retryRecoveryLater(
    Effect.gen(function* () {
      const linked = links.disabled === undefined ? yield* links.names : [];
      const done = yield* Effect.forEach(
        [hereId, ...linked.map((link) => link.environmentId)],
        (environmentId) =>
          retryRecoveryLater(recoverClaimsIn(environmentId).pipe(Effect.timeout("10 minutes"))),
        { concurrency: 4 },
      );
      return done.every(Boolean);
    }),
  ).pipe(
    Effect.filterOrFail(
      (done) => done,
      () => "unfinished" as const,
    ),
    Effect.retry(claimRecoveryRetry),
    Effect.ignore,
  );

  const start: RemoteDelegation["Service"]["start"] = () =>
    forkParked(
      Effect.gen(function* () {
        yield* Effect.forkIn(recoverClaims, followers);
        const open = yield* projections.getOpenRemoteDelegatedTasks;
        for (const siblings of Object.values(Arr.groupBy(open, (task) => task.parentThreadId))) {
          const { parentThreadId } = siblings[0];
          const jobs = yield* readQuietJobs(
            parentThreadId,
            siblings.map((task) => task.taskId),
          );
          for (const { taskId } of siblings) {
            const job = jobs.get(taskId);
            if (job === undefined)
              yield* follow(parentThreadId, taskId).pipe(Effect.forkIn(followers));
            else yield* retire(job);
          }
        }
      }).pipe(Effect.ignoreCause({ log: true })),
    );

  const wakeTask: NonNullable<RemoteDelegation["Service"]["wakeTask"]> = Effect.fn(
    "RemoteDelegation.wakeTask",
    { attributes: routineSpan },
  )(function* (parentThreadId, taskId) {
    if (!coldByTaskId.has(taskId)) return;
    touchedAt.set(taskId, DateTime.toEpochMillis(yield* DateTime.now));
    removeCold(taskId);
    yield* follow(parentThreadId, taskId, false).pipe(Effect.forkIn(followers));
  });

  const wakeRemoteChild: NonNullable<RemoteDelegation["Service"]["wakeRemoteChild"]> = Effect.fn(
    "RemoteDelegation.wakeRemoteChild",
    { attributes: routineSpan },
  )(function* (environmentId, childThreadId) {
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    const targets: Array<{ readonly parentThreadId: ThreadId; readonly taskId: NodeId }> = [];
    const coldIds = coldByChild.get(childKey(environmentId, childThreadId));
    if (coldIds !== undefined) {
      for (const taskId of Array.from(coldIds)) {
        const entry = coldByTaskId.get(taskId);
        if (entry !== undefined) {
          touchedAt.set(taskId, nowMs);
          removeCold(taskId);
          targets.push({ parentThreadId: entry.parentThreadId, taskId });
        }
      }
    }
    for (const job of quiet.values()) {
      if (job.environmentId === environmentId && job.pair.childThreadId === childThreadId) {
        touchedAt.set(job.pair.taskId, nowMs);
        targets.push({ parentThreadId: job.parentThreadId, taskId: job.pair.taskId });
      }
    }
    yield* Effect.forEach(
      targets,
      ({ parentThreadId, taskId }) =>
        follow(parentThreadId, taskId, true).pipe(Effect.forkIn(followers)),
      { discard: true },
    );
  });

  return RemoteDelegation.of({
    delegate,
    delegateGroup,
    ensureFollowing,
    acceptedAsTask,
    cancel,
    runStatus,
    watchRefusal,
    delegationClaims,
    start,
    view,
    requestStop,
    wakeTask,
    wakeRemoteChild,
  });
});

/** A defect, logged, as a failure, so a retry covers it. */
const failOnDefect = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.catchDefect(effect, (defect) =>
    Effect.logWarning("A remote task's follower hit a defect", Cause.die(defect)).pipe(
      Effect.andThen(Effect.fail(new Cause.UnknownError(defect, "A follower hit a defect."))),
    ),
  );

/**
 * Whether the latest snapshot says the job is quiet there. A confirmed Stop alone does not,
 * since later direct input there is independent work.
 */
const quietThere = (task: OrchestrationV2Subagent) => {
  const snapshot = task.remoteChild?.snapshot;
  const stop = task.remoteChild?.stop;
  return (
    snapshot?.workState === "result_available" &&
    snapshot.queuedRuns === 0 &&
    snapshot.pendingQuestions === 0 &&
    !snapshot.recoveryWaiting &&
    // A cancel still owed keeps its follower out of the shared watch.
    task.remoteChild?.cancelIntent === undefined &&
    (stop?.state === "confirmed" || (stop === undefined && task.result !== null))
  );
};

/** The Stop identity of a cancel with this key; a Run group cancel derives its members' from it. */
export const cancelRequestId = (namespace: string, clientRequestId: string) =>
  `cancel:${encodeURIComponent(namespace)}:${clientRequestId}`;

/** Whether the task's current Stop still has to reach the destination. */
const stopOwed = (remote: OrchestrationV2RemoteTaskChild) => {
  const stop = remote.stop;
  if (stop === undefined) return false;
  const failedExecution =
    stop.destinationCommandId !== undefined &&
    remote.snapshot?.stopExecution?.commandId === stop.destinationCommandId &&
    remote.snapshot.stopExecution.state === "failed";
  return stop.state === "pending" || (stop.state === "unconfirmed" && !failedExecution);
};

/** A refused Stop answers its cancel as a local cancel of a thread above the caller's modes. */
const stopRefused = (refusal: PeerTaskStopRefusal | undefined, label: string) =>
  new OrchestratorMcpFailure({
    code:
      refusal === "runtime_mode"
        ? "runtime_mode_escalation_denied"
        : refusal === "interaction_mode"
          ? "interaction_mode_escalation_denied"
          : "capability_denied",
    message: `${label} refused the Stop${refusal === undefined ? "" : ` (${refusal.replaceAll("_", " ")})`}; the task keeps running there and its result is still owed.`,
  });

const isTerminal = (status: string) =>
  status === "completed" ||
  status === "failed" ||
  status === "cancelled" ||
  status === "interrupted" ||
  status === "rolled_back";

const terminalStatus = (status: string): "completed" | "failed" | "cancelled" | "interrupted" =>
  status === "completed" || status === "failed" || status === "interrupted" ? status : "cancelled";

export const layer = Layer.effect(RemoteDelegation, make);
