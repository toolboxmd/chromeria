import {
  type AgentFeedbackMode,
  type AuthMcpClientAccess,
  type AuthMcpGrantLimits,
  type EnvironmentId,
  McpCapabilityUnavailableError,
  OrchestratorMcpFailure,
  PreviewAutomationUnavailableError,
  type ProviderInstanceId,
  type ProviderInteractionMode,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2PendingBackgroundTask,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  type RunId,
  type RuntimeMode,
  type ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type { McpToolExposureMode } from "@t3tools/provider-core/server/mcpSession";
import { formatThreadLink, hostedThreadLink } from "@t3tools/shared/threadLinks";

const ALL_MCP_CAPABILITIES = [
  "preview",
  "orchestration",
  "worktree",
  "device",
  "pull-requests",
  "issues",
  "background-wait",
] as const;
export type McpCapability = (typeof ALL_MCP_CAPABILITIES)[number];

export interface McpThreadCaller {
  readonly threadId: ThreadId;
  readonly providerSessionId: string;
  readonly providerInstanceId: ProviderInstanceId;
  /** A delegated child task; its parent owns the work it hands back. */
  readonly subagent?: boolean;
  /**
   * Server-internal marker for an active in-process Promachos voice call bound to this thread.
   * Never set from external headers; lets an idle unarchived voice-bound thread call
   * thread-scoped MCP tools (such as web_search, web_read, and current-project schedule_task).
   */
  readonly voiceCall?: boolean;
  /**
   * Server-internal authenticated session id backing an active Promachos voice call.
   * Used by PeerAuthority to bind idle voice-thread peer forwards to the live revocable session.
   */
  readonly voiceSessionId?: string;
}

export interface McpClientCaller {
  readonly sessionId: string;
  readonly label: string;
  readonly access: AuthMcpClientAccess;
  readonly limits?: AuthMcpGrantLimits;
  /**
   * Another T3 Code environment's peer link. What it starts here carries its
   * session as `linkOrigin`, and it changes only that work (`linkOrigin.ts`).
   */
  readonly linked?: boolean | undefined;
  /** When a peer link's session ends unless it is used again, answered as `T3-Link-Expires-At`. */
  readonly linkExpiresAt?: DateTime.Utc | undefined;
  /**
   * Narrower modes the client asked for on this request (`T3-Mode-Limit`):
   * another environment passing on the limits of the agent it calls for.
   */
  readonly narrowedTo?: ClientModes | undefined;
  /** A linked environment's thread this request is made for (`T3-Sender-Thread`). */
  readonly senderThread?: OrchestrationV2LinkedSender | undefined;
  /** An outside client's thread links go through this hosted app, as Copy thread's do. */
  readonly hostedAppUrl?: string | undefined;
  /**
   * The Promachos thread in the linked environment this call answers for
   * (`T3-Promachos-Thread`), set only on a peer link (toolboxmd/chromeria#532).
   */
  readonly promachosThreadId?: ThreadId | undefined;
}

/**
 * `T3-Mode-Limit: <runtimeMode>/<interactionMode>` lets an OAuth client cap
 * a request below what it was approved with: another environment passes on
 * the limits of the agent it calls for. It can only narrow (see
 * `clientModeCeiling`), so a client gains nothing by sending a broad one.
 */
export const MODE_LIMIT_HEADER = "t3-mode-limit";
export const PROMACHOS_THREAD_HEADER = "t3-promachos-thread";

/**
 * `T3-Link-Expires-At: <ISO time>` answers a peer link's request with when its
 * session now ends. Using a link renews it, so the linking side keeps this.
 */
export const LINK_EXPIRES_AT_HEADER = "t3-link-expires-at";

/**
 * `T3-Sender-Thread: <environmentId>/<threadId>/<title>`, each URI-encoded: the
 * thread another environment makes a request for, so what it sends here can name
 * it. Read only from a linked client.
 */
export const SENDER_THREAD_HEADER = "t3-sender-thread";

/**
 * `T3-Link-Label: <URI-encoded name>`: a linked environment's current name. The
 * session keeps the name it had when it paired, so a rename reaches here this way.
 * Read only from a linked client.
 */
export const LINK_LABEL_HEADER = "t3-link-label";

export interface ClientModes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

const runtimeModeRank: Record<RuntimeMode, number> = {
  "approval-required": 0,
  "auto-accept-edits": 1,
  auto: 2,
  "full-access": 3,
};
const interactionModeRank: Record<ProviderInteractionMode, number> = { plan: 0, default: 1 };

/**
 * The modes a client caller's writes are capped at: what it was approved
 * with, narrowed by what it asked for on this request. A read-only client
 * never reaches a write (`McpToolAccess` refuses it first), so it maps to the
 * lowest runtime mode rather than to nothing.
 */
export const clientModeCeiling = (client: McpClientCaller | undefined): ClientModes => {
  const approved: ClientModes = {
    runtimeMode:
      client === undefined || client.access === "read-only" ? "approval-required" : client.access,
    interactionMode: "default",
  };
  return intersectModes(approved, client?.narrowedTo);
};

/**
 * A client approved above an administrator's runtime-mode ceiling acts as if it had narrowed
 * itself to the ceiling, so what it starts and schedules is not refused for a mode it never chose.
 */
export const withRuntimeModeCeiling = (
  scope: McpInvocationScope,
  ceiling: RuntimeMode | undefined,
): McpInvocationScope => {
  if (ceiling === undefined) return scope;
  if (scope.client === undefined) return { ...scope, runtimeModeCeiling: ceiling };
  const asked = scope.client.narrowedTo;
  return {
    ...scope,
    runtimeModeCeiling: ceiling,
    client: {
      ...scope.client,
      narrowedTo: {
        runtimeMode:
          asked !== undefined && runtimeModeRank[asked.runtimeMode] < runtimeModeRank[ceiling]
            ? asked.runtimeMode
            : ceiling,
        interactionMode: asked?.interactionMode ?? "default",
      },
    },
  };
};

/** Narrow a caller's derived mode limits by the server's managed runtime-mode ceiling. */
export const applyRuntimeModeCeiling = (
  limits: ClientModes,
  ceiling: RuntimeMode | undefined,
): ClientModes =>
  ceiling === undefined
    ? limits
    : intersectModes(limits, { runtimeMode: ceiling, interactionMode: "default" });

/** Thread callers default to their own thread; client callers need thread for tools that act as the caller. */
/** Intersect mode ceilings without inventing a caller or credential. */
export const intersectModes = (
  approved: ClientModes,
  asked: ClientModes | undefined,
): ClientModes =>
  asked === undefined
    ? approved
    : {
        runtimeMode:
          runtimeModeRank[asked.runtimeMode] < runtimeModeRank[approved.runtimeMode]
            ? asked.runtimeMode
            : approved.runtimeMode,
        interactionMode:
          interactionModeRank[asked.interactionMode] < interactionModeRank[approved.interactionMode]
            ? asked.interactionMode
            : approved.interactionMode,
      };

/**
 * A thread caller's omitted target falls back to its own thread; a client
 * caller has no own thread, so tools that act as the caller (delegate_task,
 * preview, worktree handoff) need `thread`.
 */
export interface McpInvocationScope {
  readonly bareToolNames?: ReadonlyArray<string>;
  /** Frozen migration ceiling for pre-protocol linked work, without invented remote provenance. */
  readonly legacyPeerCeiling?: import("@t3tools/contracts").PeerCeiling;
  /** Server-verified durable authority, absent for legacy and ordinary local callers. */
  readonly authority?: import("../peer/PeerAuthority.ts").Authority;
  /**
   * Server-verified active owner run id pinned for local device tool invocations
   * on a peer-created thread. Never set from external headers or tool params.
   */
  readonly ownerDeviceRunId?: import("@t3tools/contracts").RunId;
  readonly environmentId: EnvironmentId;
  readonly capabilities: ReadonlySet<McpCapability>;
  readonly issuedAt: number;
  readonly requestNamespace: string;
  readonly thread: McpThreadCaller | undefined;
  readonly client: McpClientCaller | undefined;
  /** False while a managed policy turns links off here. */
  readonly linkedEnvironments?: boolean;
  /** The Agent feedback mode here; `/mcp` reads it per request. Unset is off. */
  readonly agentFeedback?: AgentFeedbackMode;
  /** The broadest runtime mode an administrator lets a thread run in here. Unset is full access. */
  readonly runtimeModeCeiling?: RuntimeMode | undefined;
  /** True while Labs → Workflows is on here; `/mcp` reads it per request. Unset is off. */
  readonly workflows?: boolean;
  /** True while Labs → Thread groups is on here; `/mcp` reads it per request. Unset is off. */
  readonly threadGroups?: boolean;
  /**
   * The origin this `/mcp` request reached, e.g. a T3 Connect tunnel. Hosted clients cannot
   * see the URL they were configured with, so links they must fetch carry it. Unset in-process.
   */
  readonly origin?: string | undefined;
  /** False when the calling thread's project is on no forge T3 reads; `/mcp` reads it per request. */
  readonly forge?: boolean;
  /** Set from `t3-tool-exposure` when an ACP client defers optional T3 MCP tools. */
  readonly toolExposure?: McpToolExposureMode | undefined;
}

/**
 * T3 Code renders `t3-thread://` links as thread chips. Other MCP clients cannot open them, so
 * they get the hosted link Copy thread copies, which opens the thread in either app or a browser.
 * A known `title` labels the chip for clients that cannot load this environment's threads.
 */
export const threadLinkFor = (
  scope: Pick<McpInvocationScope, "environmentId" | "client">,
  threadId: ThreadId,
  title?: string,
): string => {
  const hostedAppUrl = scope.client?.hostedAppUrl;
  const ref = { environmentId: scope.environmentId, threadId };
  return hostedAppUrl === undefined
    ? formatThreadLink(ref, title)
    : hostedThreadLink(ref, hostedAppUrl);
};

export class McpInvocationContext extends Context.Service<
  McpInvocationContext,
  McpInvocationScope
>()("t3/mcp/McpInvocationContext") {}

export const pendingUploadOwner = (scope: McpInvocationScope): string =>
  scope.thread?.threadId ?? scope.requestNamespace;

/**
 * `McpSchema.EnabledWhen` for tools a delegated child must not see or call.
 * EnabledWhen only receives the MCP client profile, so read the T3 caller from the request fiber.
 */
export const hiddenFromSubagents = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.thread?.subagent !== true;
};

/**
 * `McpSchema.EnabledWhen` for tools that act as the calling thread: a client
 * from outside has none. Discovery only; `McpToolAccess` still refuses the
 * call, and `toLayer` requires this on every thread-bound declaration.
 */
export const hiddenFromOutsideClients = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  // Fork: a linked peer acts for its source thread, so it keeps these tools.
  return scope === undefined || scope.thread !== undefined || scope.client?.linked === true;
};

/** `hiddenFromOutsideClients`, and hidden from a thread whose provider cannot hold for background work. */
export const hiddenWithoutBackgroundWait = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return (
    scope === undefined || (scope.thread !== undefined && scope.capabilities.has("background-wait"))
  );
};

/** `McpSchema.EnabledWhen` for tools only a client outside a thread drives, such as the CLI. */
export const hiddenFromThreads = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.thread === undefined;
};

/**
 * `McpSchema.EnabledWhen` for tools one environment calls on another over a link, which no agent
 * and no other outside client is offered. Discovery only: the handler refuses the call too.
 */
export const linkedCallersOnly = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.client?.linked === true;
};

/** `McpSchema.EnabledWhen` for tools that only serve links, hidden while a policy turns them off. */
export const hiddenWhileLinksOff = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.linkedEnvironments !== false;
};

/** `McpSchema.EnabledWhen` for thread group tools. Discovery only: the handler refuses the call too. */
export const hiddenWhileThreadGroupsOff = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.threadGroups === true;
};

/** `McpSchema.EnabledWhen` for agent feedback tools, for every client including `t3 feedback`. */
export const hiddenWhileFeedbackOff = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.agentFeedback !== undefined && scope.agentFeedback !== "off";
};

/** `McpSchema.EnabledWhen` for workflow event types: outside clients only, while Workflows is on. */
export const hiddenUnlessWorkflowEvents = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope !== undefined && scope.thread === undefined && scope.workflows === true;
};

/** `McpSchema.EnabledWhen` for tools that act on the thread's forge, hidden where it has none. */
export const hiddenWithoutForge = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.forge !== false;
};

export type McpCapabilityError<C extends McpCapability> = C extends "preview"
  ? PreviewAutomationUnavailableError
  : McpCapabilityUnavailableError;

const missingCapability = (
  invocation: McpInvocationScope,
  capability: McpCapability,
): PreviewAutomationUnavailableError | McpCapabilityUnavailableError => {
  const fields = {
    environmentId: invocation.environmentId,
    ...(invocation.thread === undefined
      ? {}
      : {
          threadId: invocation.thread.threadId,
          providerSessionId: invocation.thread.providerSessionId,
          providerInstanceId: invocation.thread.providerInstanceId,
        }),
  };
  return capability === "preview"
    ? new PreviewAutomationUnavailableError({ capability, ...fields })
    : new McpCapabilityUnavailableError({ capability, ...fields });
};

export const requireMcpCapability = <const C extends McpCapability>(
  capability: C,
): Effect.Effect<McpInvocationScope, McpCapabilityError<C>, McpInvocationContext> =>
  McpInvocationContext.pipe(
    Effect.filterOrFail(
      (invocation) => invocation.capabilities.has(capability),
      (invocation) => missingCapability(invocation, capability) as McpCapabilityError<C>,
    ),
    Effect.withSpan("mcp.requireCapability"),
  );

export const requireThreadMcpCapability = <const C extends "preview" | "device">(
  capability: C,
): Effect.Effect<McpThreadInvocationScope, McpCapabilityError<C>, McpInvocationContext> =>
  McpInvocationContext.pipe(
    Effect.filterOrFail(
      (invocation): invocation is McpThreadInvocationScope =>
        invocation.capabilities.has(capability) && invocation.thread !== undefined,
      (invocation) => missingCapability(invocation, capability) as McpCapabilityError<C>,
    ),
    Effect.withSpan("mcp.requireCapability"),
  );

const threadCallerRequired = (operation: string) =>
  new OrchestratorMcpFailure({
    code: "thread_credential_required",
    message: `${operation} acts as the calling T3 thread, so it needs an agent running inside T3 Code. This MCP client signed in from outside a thread.`,
  });

export type McpThreadInvocationScope = McpInvocationScope & { readonly thread: McpThreadCaller };

export const requireThreadScope = (scope: McpInvocationScope, operation: string) =>
  scope.thread === undefined
    ? Effect.fail(threadCallerRequired(operation))
    : Effect.succeed(scope as McpThreadInvocationScope);

/**
 * A caller's thread is live while it is not archived, runs on the caller's provider instance, and has
 * an active run or a background subagent that instance started. A background subagent outlives its
 * run and uses its thread's credential, revoked when the provider process goes away.
 */
export const isLiveCallerShell = (
  shell: Pick<
    OrchestrationV2ThreadShell,
    "archivedAt" | "activeRunId" | "providerInstanceId" | "pendingBackgroundTasks"
  > | null,
  providerInstanceId: ProviderInstanceId | undefined,
) =>
  shell !== null &&
  shell.archivedAt === null &&
  shell.providerInstanceId === providerInstanceId &&
  (shell.activeRunId !== null ||
    (shell.pendingBackgroundTasks?.some(
      (task) => task.kind === "subagent" && task.providerInstanceId === providerInstanceId,
    ) ??
      false));

const resolvePendingSubagentRunId = (
  task: Pick<OrchestrationV2PendingBackgroundTask, "taskId" | "runId" | "nativeItemId">,
  records?: {
    readonly turnItems?: ReadonlyArray<
      Pick<OrchestrationV2TurnItem, "id" | "runId" | "nativeItemRef">
    >;
    readonly subagents?: ReadonlyArray<
      Pick<OrchestrationV2Subagent, "id" | "runId" | "nativeTaskRef">
    >;
  },
): RunId | null =>
  task.runId ??
  records?.turnItems?.find(
    (item) =>
      String(item.id) === task.taskId ||
      item.nativeItemRef?.nativeId === task.taskId ||
      (task.nativeItemId !== undefined &&
        (String(item.id) === task.nativeItemId ||
          item.nativeItemRef?.nativeId === task.nativeItemId)),
  )?.runId ??
  records?.subagents?.find(
    (entry) =>
      String(entry.id) === task.taskId ||
      entry.nativeTaskRef?.nativeId === task.taskId ||
      (task.nativeItemId !== undefined &&
        (String(entry.id) === task.nativeItemId ||
          entry.nativeTaskRef?.nativeId === task.nativeItemId)),
  )?.runId ??
  null;

/**
 * The unambiguous run owning the caller's live execution: the active run, or when idle with
 * background subagents for this provider instance, their single shared originating run.
 * Returns null when no run is live or when background subagents span multiple or unknown runs.
 */
export const callingRunIdForShell = (
  shell: Pick<
    OrchestrationV2ThreadShell,
    "archivedAt" | "activeRunId" | "providerInstanceId" | "pendingBackgroundTasks"
  > | null,
  providerInstanceId: ProviderInstanceId | undefined,
  records?: {
    readonly turnItems?: ReadonlyArray<
      Pick<OrchestrationV2TurnItem, "id" | "runId" | "nativeItemRef">
    >;
    readonly subagents?: ReadonlyArray<
      Pick<OrchestrationV2Subagent, "id" | "runId" | "nativeTaskRef">
    >;
  },
): RunId | null => {
  if (
    shell === null ||
    shell.archivedAt !== null ||
    shell.providerInstanceId !== providerInstanceId
  ) {
    return null;
  }
  const liveSubagents = (shell.pendingBackgroundTasks ?? []).filter(
    (task) => task.kind === "subagent" && task.providerInstanceId === providerInstanceId,
  );
  let sharedRunId: RunId | null = shell.activeRunId;
  if (liveSubagents.length === 0) {
    return sharedRunId;
  }
  for (const task of liveSubagents) {
    const resolvedRunId = resolvePendingSubagentRunId(task, records);
    if (resolvedRunId === null) {
      return null;
    }
    if (sharedRunId === null) {
      sharedRunId = resolvedRunId;
    } else if (sharedRunId !== resolvedRunId) {
      return null;
    }
  }
  return sharedRunId;
};

/**
 * Whether `hasConflictingBackgroundSubagent` needs `turnItems` to resolve a pending subagent
 * task that lacks both `task.runId` and a matching entry in `subagents`. Avoids scanning full
 * turn-item history on the common path where no such pending subagent exists.
 */
export const needsTurnItemsForSubagentConflict = (
  threadId: ThreadId,
  providerInstanceId: ProviderInstanceId | undefined,
  records: {
    readonly providerThreads?: ReadonlyArray<
      Pick<
        OrchestrationV2ProviderThread,
        "appThreadId" | "providerInstanceId" | "pendingBackgroundTasks"
      >
    >;
    readonly subagents?: ReadonlyArray<
      Pick<OrchestrationV2Subagent, "id" | "runId" | "nativeTaskRef">
    >;
  },
): boolean =>
  (records.providerThreads ?? []).some(
    (pt) =>
      pt.appThreadId === threadId &&
      pt.providerInstanceId === providerInstanceId &&
      (pt.pendingBackgroundTasks ?? []).some(
        (task) =>
          task.kind === "subagent" &&
          task.runId === undefined &&
          !(records.subagents ?? []).some(
            (entry) =>
              entry.runId !== null &&
              (String(entry.id) === task.taskId ||
                entry.nativeTaskRef?.nativeId === task.taskId ||
                (task.nativeItemId !== undefined &&
                  (String(entry.id) === task.nativeItemId ||
                    entry.nativeTaskRef?.nativeId === task.nativeItemId))),
          ),
      ),
  );

/**
 * Whether any live background subagent sharing this thread's credential belongs to a run other
 * than `expectedRunId`. Filters `providerThreads` by `appThreadId` to ignore delegated child threads.
 */
export const hasConflictingBackgroundSubagent = (
  threadId: ThreadId,
  providerInstanceId: ProviderInstanceId | undefined,
  expectedRunId: RunId,
  records: {
    readonly providerThreads?: ReadonlyArray<
      Pick<
        OrchestrationV2ProviderThread,
        "appThreadId" | "providerInstanceId" | "pendingBackgroundTasks"
      >
    >;
    readonly subagents?: ReadonlyArray<
      Pick<
        OrchestrationV2Subagent,
        "id" | "runId" | "origin" | "providerInstanceId" | "status" | "nativeTaskRef"
      >
    >;
    readonly turnItems?: ReadonlyArray<
      Pick<OrchestrationV2TurnItem, "id" | "runId" | "nativeItemRef">
    >;
  },
): boolean => {
  const ambiguous = (runId: RunId | null | undefined) => runId == null || runId !== expectedRunId;
  const hasConflictingProviderTask = (records.providerThreads ?? []).some(
    (pt) =>
      pt.appThreadId === threadId &&
      pt.providerInstanceId === providerInstanceId &&
      (pt.pendingBackgroundTasks ?? []).some(
        (task) => task.kind === "subagent" && ambiguous(resolvePendingSubagentRunId(task, records)),
      ),
  );
  if (hasConflictingProviderTask) return true;
  return (records.subagents ?? []).some(
    (entry) =>
      entry.origin === "provider_native" &&
      entry.providerInstanceId === providerInstanceId &&
      (entry.status === "pending" || entry.status === "running" || entry.status === "waiting") &&
      ambiguous(entry.runId),
  );
};
