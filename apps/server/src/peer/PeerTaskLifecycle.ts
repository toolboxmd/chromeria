import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { routineSpan } from "@t3tools/shared/observability";
import * as Receipts from "../orchestration-v2/CommandReceiptStore.ts";
import { PROCESS_BOUND_EFFECT_TYPES, EffectOutboxV2 } from "../orchestration-v2/EffectOutbox.ts";
import {
  executionPurposeOf,
  OrchestratorMcpFailure,
  type PeerTaskLifecycleRequest,
  type PeerSettledTasksRequest,
  type PeerSettledTasksResult,
  type NodeId,
  type OrchestrationV2Run,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2TurnItem,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2Subagent,
  type OrchestrationV2RuntimeRequest,
  type ThreadId,
  type PeerTaskLifecycleResult,
  type PeerTaskSnapshot,
  type PeerTaskStopRefusal,
  type PeerTaskResult,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2ThreadProjection,
  EventId,
  CommandId,
} from "@t3tools/contracts";
import { sha256 } from "@noble/hashes/sha2";
import * as Hex from "effect/encoding/Hex";
import { DispatchModeLimit } from "../orchestration-v2/DispatchModeLimit.ts";
import { readStopDescendantIds } from "../childThreads/stopDescendants.ts";
import { clientModeCeiling, type McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { assertTargetWithinLimits } from "../mcp/threadAccess.ts";
import * as Schema from "effect/Schema";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import {
  delegatedTaskProgress,
  subagentResultForRun,
} from "@t3tools/provider-core/server/subagentProjection";
import { restartCutView } from "@t3tools/shared/restartCut";

import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as Events from "../orchestration-v2/EventStore.ts";
import { RecoveryWaitState } from "./recoveryWait.ts";

export class PeerTaskLifecycle extends Context.Service<
  PeerTaskLifecycle,
  {
    /**
     * `typedOutcomes`: the source decodes `stop_refused` and `pair_gone`, so they are answered
     * instead of failing, after the pair and its generation are authenticated.
     */
    readonly execute: (
      scope: McpInvocationScope,
      input: PeerTaskLifecycleRequest,
      typedOutcomes?: boolean,
    ) => Effect.Effect<PeerTaskLifecycleResult, OrchestratorMcpFailure>;
    /** Waits on many quiet jobs at once and names those with lifecycle activity since their snapshot. */
    readonly settled: (
      scope: McpInvocationScope,
      input: PeerSettledTasksRequest,
    ) => Effect.Effect<PeerSettledTasksResult, OrchestratorMcpFailure>;
  }
>()("t3/peer/PeerTaskLifecycle") {}

const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
/** A Stop can be refused while the thread keeps running. */
const stopRefusal = (error: OrchestratorMcpFailure): PeerTaskStopRefusal | undefined =>
  error.code === "runtime_mode_escalation_denied"
    ? "runtime_mode"
    : error.code === "interaction_mode_escalation_denied"
      ? "interaction_mode"
      : error.code === "task_not_cancellable"
        ? "policy"
        : undefined;
const remoteWork = (task: OrchestrationV2Subagent) => {
  const remote = task.remoteChild;
  if (remote === undefined) return undefined;
  const snapshot = remote.snapshot;
  const stopping =
    remote.stop !== undefined &&
    ["pending", "unconfirmed", "acknowledged"].includes(remote.stop.state);
  const followingUp =
    task.result !== null && snapshot !== undefined && snapshot.workState !== "result_available";
  return {
    remote,
    stopping,
    incomplete: remote.availability !== "current" || snapshot?.incomplete !== false,
    pendingChildren: Number(stopping) + Number(followingUp) + (snapshot?.pendingChildren ?? 0),
    recoveryWaiting: snapshot?.recoveryWaiting === true,
  };
};

const remoteWorkPending = (task: OrchestrationV2Subagent) => {
  const work = remoteWork(task);
  return (
    work !== undefined && (work.incomplete || work.pendingChildren > 0 || work.recoveryWaiting)
  );
};

const lifecycleTypes = [
  "run.created",
  "run.updated",
  "run.background-work-cancelled",
  "subagent.updated",
  "provider-thread.updated",
  "provider-turn.updated",
  "runtime-request.updated",
  "turn-item.updated",
  "thread.created",
  "thread.metadata-updated",
  "thread.archived",
  "thread.unarchived",
  "thread.deleted",
  "thread.settled",
  "thread.unsettled",
  "thread.runtime-mode-updated",
  "thread.interaction-mode-updated",
  "thread.model-selection-updated",
  "thread.provider-switched",
] as const satisfies ReadonlyArray<OrchestrationV2DomainEvent["type"]>;
const executionEffects = [
  ...PROCESS_BOUND_EFFECT_TYPES,
  "provider-runtime.continue",
  "provider-session.detach",
  "delegated-tasks.stop",
] as const;
const lifecycleTypeSet = new Set<string>(lifecycleTypes);
const requestItemTypes = ["user_input_request", "approval_request"] as const;

const requestDetail = (requestId: string, items: ReadonlyArray<OrchestrationV2TurnItem>) => {
  const item = items.find(
    (item) =>
      (item.type === "user_input_request" || item.type === "approval_request") &&
      item.requestId === requestId,
  );
  const text =
    item?.type === "user_input_request"
      ? json(item.questions)
      : item?.type === "approval_request"
        ? json({
            requestKind: item.requestKind,
            prompt: item.prompt,
            appName: item.appName,
            options: item.options,
          })
        : undefined;
  return text === undefined
    ? {}
    : {
        detail:
          text.length <= 4096 ? text : `${text.slice(0, 4048)} [truncated; read the full request]`,
      };
};

const make = Effect.gen(function* () {
  const threads = yield* Threads.ThreadManagementService;
  const events = yield* Events.EventStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const receipts = yield* Receipts.CommandReceiptStoreV2;
  const outbox = yield* EffectOutboxV2;
  const recovery = yield* RecoveryWaitState;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_task_stop_receipts (command_id TEXT PRIMARY KEY, semantic_json TEXT NOT NULL)`;
  yield* sql`CREATE TABLE IF NOT EXISTS peer_task_observation_ack (task_id TEXT PRIMARY KEY, cursor INTEGER NOT NULL)`;
  // Left to choose, SQLite walks every thread's events by sequence; on a busy machine that
  // outlives the source's request, and the source never learns the job finished.
  const threadEvents = sql`orchestration_events INDEXED BY idx_orchestration_events_agent_stream_sequence WHERE application_event_version=2 AND aggregate_kind='thread'`;
  const unavailable = () =>
    new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "The delegated lifecycle observation is unavailable.",
    });
  // Cache each root job's descendant thread set across settled polls; invalidate on subagent or retirement events.
  const MAX_DESCENDANT_CACHE_ROOTS = 2048;
  const descendantCache = new Map<ThreadId, ReadonlySet<string>>();
  const threadToRoots = new Map<string, Set<ThreadId>>();
  let descendantCacheSeq = 0;
  const evictDescendantRoot = (root: ThreadId) => {
    const cached = descendantCache.get(root);
    if (cached === undefined) return;
    descendantCache.delete(root);
    for (const member of cached) {
      const roots = threadToRoots.get(member);
      if (roots === undefined) continue;
      roots.delete(root);
      if (roots.size === 0) threadToRoots.delete(member);
    }
  };
  const cacheDescendantRoot = (root: ThreadId, jobThreads: ReadonlySet<string>) => {
    evictDescendantRoot(root);
    if (descendantCache.size >= MAX_DESCENDANT_CACHE_ROOTS) {
      const oldest = descendantCache.keys().next().value;
      if (oldest !== undefined) evictDescendantRoot(oldest);
    }
    descendantCache.set(root, jobThreads);
    for (const member of jobThreads) {
      let roots = threadToRoots.get(member);
      if (roots === undefined) {
        roots = new Set();
        threadToRoots.set(member, roots);
      }
      roots.add(root);
    }
  };
  const syncDescendantCache = Effect.fnUntraced(function* (through: number) {
    if (descendantCache.size === 0) {
      descendantCacheSeq = through;
      return;
    }
    if (through === descendantCacheSeq) return;
    if (through < descendantCacheSeq || through - descendantCacheSeq > 5_000) {
      descendantCache.clear();
      threadToRoots.clear();
      descendantCacheSeq = through;
      return;
    }
    const changed = yield* sql<{ readonly stream_id: string }>`
      SELECT DISTINCT stream_id FROM orchestration_events
      WHERE sequence > ${descendantCacheSeq}
        AND sequence <= ${through}
        AND application_event_version = 2
        AND aggregate_kind = 'thread'
        AND event_type IN ('subagent.updated', 'thread.archived', 'thread.unarchived', 'thread.deleted')
    `.pipe(NodeSqliteClient.readOnly);
    for (const { stream_id } of changed) {
      const roots = threadToRoots.get(stream_id);
      if (roots === undefined) continue;
      for (const root of Array.from(roots)) evictDescendantRoot(root);
    }
    descendantCacheSeq = through;
  });
  const resolveJobThreads = Effect.fnUntraced(function* (rootThreadId: ThreadId) {
    const cached = descendantCache.get(rootThreadId);
    if (cached !== undefined) return cached;
    // The same threads the job's snapshot sequence covers.
    const threadsOfJob = new Set<string>([rootThreadId]);
    const queue: Array<ThreadId> = [rootThreadId];
    for (let index = 0; index < queue.length && threadsOfJob.size < 256; index++) {
      const records = yield* threads.getThreadRecords(queue[index]!, ["subagents"]);
      // Like `observe`, a retired descendant counts but its own work does not.
      if (index > 0 && (records.thread.archivedAt !== null || records.thread.deletedAt !== null))
        continue;
      for (const task of records.subagents) {
        if (threadsOfJob.size >= 256) break;
        if (task.childThreadId === null || threadsOfJob.has(task.childThreadId)) continue;
        threadsOfJob.add(task.childThreadId);
        queue.push(task.childThreadId);
      }
    }
    cacheDescendantRoot(rootThreadId, threadsOfJob);
    return threadsOfJob;
  });
  // A slow reader can miss several settlements. Rebuild the work tree immediately
  // before new work starts anywhere in the tree.
  const priorSettlements = Effect.fn("PeerTaskLifecycle.priorSettlements")(function* (
    root: ThreadId,
    projections: ReadonlyMap<
      ThreadId,
      Pick<OrchestrationV2ThreadProjection, "messages" | "runs" | "subagents" | "thread">
    >,
    monitors: ReadonlySet<string | null>,
    recovering: ReadonlySet<string>,
    after: number,
    throughSequence: number,
  ) {
    const history: OrchestrationV2StoredEvent[] = [];
    const state = new Map<
      ThreadId,
      {
        runs: Map<string, OrchestrationV2Run>;
        subagents: Map<string, OrchestrationV2Subagent>;
        providers: Map<string, OrchestrationV2ProviderThread>;
        retired: boolean;
        awaitingReset: string | undefined;
      }
    >();
    // Archiving a branch removes its descendants from the live snapshot, not its history.
    const historicalThreads = new Set([root]);
    const job = new Map(projections);
    const compactedRuns = new Map<string, OrchestrationV2Run>();
    const purged = new Map<ThreadId, string | undefined>();
    for (const threadId of historicalThreads) {
      const records =
        job.get(threadId) ??
        (yield* threads.getThreadRecords(threadId, ["messages", "runs", "subagents"], {
          messageRoles: ["user"],
        }));
      job.set(threadId, records);
      // Compaction keeps running events for usage history. Use the projection for
      // runs whose only surviving events are those anchors.
      for (const run of records.runs) compactedRuns.set(run.id, run);
      // Retained events override the projection. Unchanged links may predate the
      // retained log, including a whole branch above a newly resumed descendant.
      const baseline = {
        runs: new Map<string, OrchestrationV2Run>(),
        subagents: new Map(records.subagents.map((task) => [task.id, task])),
        providers: new Map<string, OrchestrationV2ProviderThread>(),
        retired: records.thread.archivedAt !== null || records.thread.deletedAt !== null,
        awaitingReset: undefined,
      };
      state.set(threadId, baseline);
      // Purge retains run starts for usage accounting. Their matching completions
      // survive on the parent task, not in the deleted thread's projection.
      if (records.thread.deletedAt !== null && records.runs.length === 0)
        purged.set(threadId, undefined);
      for (const task of records.subagents)
        if (task.childThreadId !== null) historicalThreads.add(task.childThreadId);
      let firstRetirementChange = Number.POSITIVE_INFINITY;
      for (const eventType of [
        "run.created",
        "run.updated",
        "subagent.updated",
        "provider-thread.updated",
        "thread.metadata-updated",
        "thread.settled",
        "thread.archived",
        "thread.unarchived",
        "thread.deleted",
      ] as const) {
        if (purged.has(threadId) && eventType !== "run.updated" && !eventType.startsWith("thread."))
          continue;
        yield* events.read({ threadId, eventType, throughSequence }).pipe(
          Stream.runForEach((stored) =>
            Effect.sync(() => {
              history.push(stored);
              const event = stored.event;
              if (
                event.type === "run.created" ||
                (event.type === "run.updated" && event.payload.status !== "running")
              )
                compactedRuns.delete(event.payload.id);
              if (event.type === "subagent.updated") {
                baseline.subagents.delete(event.payload.id);
                if (event.payload.childThreadId !== null)
                  historicalThreads.add(event.payload.childThreadId);
              }
              if (
                stored.sequence < firstRetirementChange &&
                (event.type === "thread.archived" ||
                  event.type === "thread.deleted" ||
                  event.type === "thread.unarchived")
              ) {
                firstRetirementChange = stored.sequence;
                baseline.retired = event.type === "thread.unarchived";
              }
            }),
          ),
        );
      }
    }
    // A retry admitted after a boundary still means its source was waiting there.
    const unfinished = new Set(recovering);
    for (const { event } of history) {
      if (event.type !== "run.created") continue;
      const source =
        event.payload.forkPrismContinuationSourceRunId ?? event.payload.restartContinuationOfRunId;
      if (source !== undefined) unfinished.add(source);
    }
    const settled = new Set<string>();
    const requested = new Set(
      job
        .get(root)!
        .messages.filter(
          (message) =>
            message.role === "user" &&
            message.notification === undefined &&
            message.senderThreadId !== root,
        )
        .map((message) => message.id),
    );
    const settledRun = (promotingRequest: boolean) => {
      const queue = new Set([root]);
      let result: OrchestrationV2Run | undefined;
      for (const id of queue) {
        const thread = state.get(id);
        if (!thread) return undefined;
        if (thread.retired) continue;
        const tasks = [...thread.subagents.values()];
        if (tasks.some(remoteWorkPending)) return undefined;
        const progress = delegatedTaskProgress({
          runs: [...thread.runs.values()].filter(
            (run) =>
              !(
                promotingRequest &&
                id === root &&
                run.status === "queued" &&
                requested.has(run.userMessageId)
              ),
          ),
          messages: job.get(id)!.messages,
          subagents: tasks,
          providerThreads: [...thread.providers.values()],
        });
        if (
          progress.state !== "result_available" ||
          !progress.resultRun ||
          thread.awaitingReset === progress.resultRun.id ||
          unfinished.has(progress.resultRun.id)
        )
          return undefined;
        if (id === root) result = progress.resultRun;
        for (const task of tasks) {
          if (task.childThreadId === null || task.result === null) continue;
          if (purged.has(task.childThreadId)) {
            const started = purged.get(task.childThreadId);
            if (
              !state.get(task.childThreadId)?.retired &&
              started !== undefined &&
              started !== task.completionSource?.runId
            )
              return undefined;
          } else queue.add(task.childThreadId);
        }
      }
      return result;
    };
    for (const { event, sequence } of history.sort((a, b) => a.sequence - b.sequence)) {
      const thread = state.get(event.threadId)!;
      if (event.type === "run.updated" && purged.has(event.threadId)) {
        if (event.payload.status === "running" && purged.get(event.threadId) !== event.payload.id) {
          const previous = sequence > after ? settledRun(false) : undefined;
          if (previous) settled.add(previous.id);
          purged.set(event.threadId, event.payload.id);
        }
        continue;
      }
      // A queued request starts after its creation. Check the preceding follow-up
      // before promotion, ignoring only the queued requests themselves.
      const promotingRequest =
        event.threadId === root &&
        event.type === "run.updated" &&
        thread.runs.get(event.payload.id)?.status === "queued" &&
        ["preparing", "starting", "running"].includes(event.payload.status) &&
        requested.has(event.payload.userMessageId);
      if (
        sequence > after &&
        (promotingRequest ||
          event.type === "run.created" ||
          (event.type === "subagent.updated" && remoteWorkPending(event.payload)))
      ) {
        const previous = settledRun(promotingRequest);
        if (previous && (!promotingRequest || previous.ordinal > 1)) settled.add(previous.id);
      }
      switch (event.type) {
        case "thread.metadata-updated":
        case "thread.settled":
          thread.awaitingReset = event.payload.limitRecovery?.autoResume
            ? event.payload.limitRecovery.runId
            : undefined;
          break;
        case "thread.archived":
        case "thread.deleted":
        case "thread.unarchived":
          thread.retired = event.type !== "thread.unarchived";
          break;
        case "subagent.updated":
          thread.subagents.set(event.payload.id, event.payload);
          break;
        case "provider-thread.updated":
          thread.providers.set(event.payload.id, event.payload);
          break;
        case "run.created":
        case "run.updated":
          if (event.threadId === root && monitors.has(event.payload.id)) break;
          thread.runs.set(event.payload.id, compactedRuns.get(event.payload.id) ?? event.payload);
          break;
      }
    }
    return settled;
  });
  // Result pages belong to a terminal commit, not today's mutable message projection.
  const resultAt = Effect.fn("PeerTaskLifecycle.resultAt", { attributes: routineSpan })(function* (
    threadId: ThreadId,
    runId: OrchestrationV2Run["id"],
    sequence: number,
    commandId: string | null,
  ) {
    const committed =
      commandId === null
        ? sequence
        : ((yield* sql<{
            through: number;
          }>`SELECT COALESCE(MAX(sequence),${sequence}) AS through FROM orchestration_events WHERE command_id=${commandId}`)[0]
            ?.through ?? sequence);
    const runs = new Map<string, OrchestrationV2Run>();
    const messages = new Map<string, OrchestrationV2ConversationMessage>();
    const turnItems = new Map<string, OrchestrationV2TurnItem>();
    const providerTurns = new Map<string, OrchestrationV2ProviderTurn>();
    yield* events.read({ threadId, throughSequence: committed }).pipe(
      Stream.runForEach((stored) =>
        Effect.sync(() => {
          const event = stored.event;
          if (event.type === "run.created" || event.type === "run.updated")
            runs.set(event.payload.id, event.payload);
          else if (event.type === "message.updated") messages.set(event.payload.id, event.payload);
          else if (event.type === "turn-item.updated")
            turnItems.set(event.payload.id, event.payload);
          else if (event.type === "provider-turn.updated")
            providerTurns.set(event.payload.id, event.payload);
        }),
      ),
    );
    const run = runs.get(runId);
    if (run === undefined) return yield* unavailable();
    return subagentResultForRun(
      {
        runs: [...runs.values()],
        messages: [...messages.values()],
        turnItems: [...turnItems.values()],
        providerTurns: [...providerTurns.values()],
      },
      run,
    ).text;
  });
  const denied = () =>
    new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "This link does not own the delegated thread.",
    });
  const owned = Effect.fn("PeerTaskLifecycle.owned")(function* (
    scope: McpInvocationScope,
    input: Pick<PeerTaskLifecycleRequest, "environmentId" | "generation" | "pair">,
  ) {
    const { pair } = input;
    if (
      scope.client?.linked !== true ||
      scope.client.access === "read-only" ||
      !scope.capabilities.has("orchestration") ||
      input.environmentId !== pair.parentEnvironmentId ||
      scope.environmentId !== pair.childEnvironmentId ||
      pair.childRunId !== null
    )
      return yield* denied();
    const { thread } = yield* threads
      .getThreadRecords(pair.childThreadId, [])
      .pipe(Effect.mapError(denied));
    const origin = thread.linkOrigin;
    if (
      origin?.sessionId !== scope.client.sessionId ||
      origin.taskId !== pair.taskId ||
      (origin.requestGeneration !== input.generation &&
        !origin.requestGeneration?.endsWith(`:${input.generation}`)) ||
      thread.delegatedFrom?.environmentId !== input.environmentId ||
      thread.delegatedFrom.threadId !== pair.parentThreadId
    )
      return yield* denied();
    return thread;
  });
  const authorizeStop = Effect.fn("PeerTaskLifecycle.authorizeStop")(function* (
    scope: McpInvocationScope,
    input: PeerTaskLifecycleRequest,
  ) {
    const child = yield* owned(scope, input);
    const modes = clientModeCeiling(scope.client);
    yield* assertTargetWithinLimits(modes, child);
    for (const id of yield* readStopDescendantIds(child.id).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.mapError(unavailable),
    )) {
      const { thread } = yield* threads.getThreadRecords(id, []).pipe(Effect.mapError(unavailable));
      yield* assertTargetWithinLimits(modes, thread);
    }
    return modes;
  });
  const execute: PeerTaskLifecycle["Service"]["execute"] = (
    scope,
    input,
    typedOutcomes = false,
  ): Effect.Effect<PeerTaskLifecycleResult, OrchestratorMcpFailure> =>
    Effect.scoped(
      Effect.gen(function* () {
        const { pair, operation } = input;
        const thread = yield* owned(scope, input);
        const retired =
          thread.deletedAt !== null
            ? ("deleted" as const)
            : thread.archivedAt !== null
              ? ("archived" as const)
              : undefined;
        if (retired !== undefined && operation.type !== "stop")
          return typedOutcomes
            ? ({ type: "pair_gone", reason: retired } as const)
            : yield* denied();
        if (operation.type === "stop") {
          // The command identity excludes semantic inputs, so a conflicting replay
          // cannot obtain another stop on a new run under the old request key.
          const key = Hex.encode(
            sha256(new TextEncoder().encode(json([pair, operation.requestId]))),
          );
          const commandId = CommandId.make(`peer-task-stop:${key}`);
          const semantic = json(input);

          const prior = yield* sql<{
            semantic_json: string;
          }>`SELECT semantic_json FROM peer_task_stop_receipts WHERE command_id=${commandId}`;
          if (prior[0] && prior[0].semantic_json !== semantic)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The stop request identity has conflicting semantics.",
            });
          const existing = yield* receipts.getByCommandId(commandId);
          if (Option.isSome(existing)) {
            if (
              existing.value.threadId !== pair.childThreadId ||
              existing.value.commandType !== "thread.stop" ||
              existing.value.status !== "accepted"
            )
              return yield* unavailable();
            return { type: "stop", commandId } as const;
          }
          if (retired !== undefined)
            return typedOutcomes
              ? ({ type: "pair_gone", reason: retired } as const)
              : yield* denied();
          const authorized = yield* authorizeStop(scope, input).pipe(Effect.result);
          if (authorized._tag === "Failure") {
            const refusal = typedOutcomes ? stopRefusal(authorized.failure) : undefined;
            if (refusal !== undefined) return { type: "stop_refused", reason: refusal } as const;
            return yield* authorized.failure;
          }
          yield* sql`INSERT INTO peer_task_stop_receipts (command_id,semantic_json) VALUES (${commandId},${semantic}) ON CONFLICT DO NOTHING`;
          const stored = yield* sql<{
            semantic_json: string;
          }>`SELECT semantic_json FROM peer_task_stop_receipts WHERE command_id=${commandId}`;
          if (stored[0]?.semantic_json !== semantic)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The stop request identity has conflicting semantics.",
            });
          yield* threads
            .dispatch({
              type: "thread.stop",
              threadId: pair.childThreadId,
              commandId,
              ...(operation.reason === undefined ? {} : { reason: operation.reason }),
            })
            .pipe(Effect.provideService(DispatchModeLimit, authorized.success));
          // The committed native outbox owns descendant stops and recovery.
          return { type: "stop", commandId } as const;
        }
        if (operation.type === "acknowledge") {
          const latest = yield* events.latestSequence();
          if (operation.through > latest)
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "The acknowledgement is ahead of the destination event log.",
            });
          yield* sql`INSERT INTO peer_task_observation_ack (task_id, cursor) VALUES (${pair.taskId}, ${operation.through}) ON CONFLICT(task_id) DO UPDATE SET cursor = MAX(cursor, excluded.cursor)`;
          return { type: "acknowledged", through: operation.through } as const;
        }
        if (operation.type === "resultText") {
          const stored = yield* events
            .read({
              threadId: pair.childThreadId,
              afterSequence: operation.sequence - 1,
              throughSequence: operation.sequence,
              limit: 1,
            })
            .pipe(Stream.runHead);
          if (
            Option.isNone(stored) ||
            stored.value.event.id !== operation.eventId ||
            stored.value.event.type !== "run.updated" ||
            stored.value.event.payload.id !== operation.runId ||
            !["completed", "failed", "cancelled", "interrupted"].includes(
              stored.value.event.payload.status,
            )
          )
            return yield* new OrchestratorMcpFailure({
              code: "capability_denied",
              message: "The result page does not name a terminal event of this delegated thread.",
            });
          const text = yield* resultAt(
            pair.childThreadId,
            operation.runId,
            operation.sequence,
            stored.value.commandId,
          );
          const part = text.slice(operation.textOffset, operation.textOffset + 50_000);
          return {
            type: "resultText",
            text: part,
            nextTextOffset:
              operation.textOffset + part.length < text.length
                ? operation.textOffset + part.length
                : null,
          } as const;
        }
        let dependencyThreads = new Set([pair.childThreadId]);
        let observedThrough = 0;
        let pendingStopEffectIds: ReadonlyArray<string> = [];
        const changes = yield* recovery.subscribe;
        const read = () =>
          sql.withTransaction(
            Effect.gen(function* () {
              const sequence = yield* events.latestSequence();
              observedThrough = sequence;
              const rootRevisions = yield* sql<{
                sequence: number;
              }>`SELECT COALESCE(MAX(sequence),0) AS sequence FROM ${threadEvents} AND stream_id=${pair.childThreadId} AND sequence<=${sequence} AND event_type IN ${sql.in(lifecycleTypes)} AND (event_type!='turn-item.updated' OR json_extract(payload_json,'$.type') IN ${sql.in(requestItemTypes)})`;
              const rootSequence = rootRevisions[0]?.sequence ?? 0;
              const child = yield* threads.getThreadRecords(
                pair.childThreadId,
                [
                  "runs",
                  "messages",
                  "turnItems",
                  "subagents",
                  "providerThreads",
                  "providerTurns",
                  "runtimeRequests",
                ],
                { turnItemTypes: requestItemTypes },
              );
              const monitors = new Set(
                child.messages
                  .filter((message) => message.notification?.source.kind === "monitor")
                  .map((message) => message.runId),
              );
              const progress = delegatedTaskProgress(child);
              const recovering = new Set<string>();
              let recoveryWaiting = false;
              for (const run of child.runs) {
                if (!["completed", "failed", "interrupted", "cancelled"].includes(run.status))
                  continue;
                const state = yield* recovery.read(pair.childThreadId, run.id);
                if (
                  state.pendingRecovery !== null ||
                  state.decision?.status === "pending" ||
                  restartCutView(run, child.runs)?.state === "continuation_pending"
                )
                  recovering.add(run.id);
              }
              const revisions = yield* sql<{
                request_id: string;
                revision: number;
              }>`SELECT CASE WHEN event_type='runtime-request.updated' THEN json_extract(payload_json, '$.id') ELSE json_extract(payload_json, '$.requestId') END AS request_id, MAX(sequence) AS revision FROM ${threadEvents} AND stream_id = ${pair.childThreadId} AND sequence <= ${sequence} AND (event_type = 'runtime-request.updated' OR (event_type='turn-item.updated' AND json_extract(payload_json,'$.requestId') IS NOT NULL)) GROUP BY request_id`;
              const revisionById = new Map(revisions.map((row) => [row.request_id, row.revision]));
              let pendingChildren = 0;
              let queuedRuns = child.runs.filter(
                (run) => run.status === "queued" && run.queueHeld !== true && !monitors.has(run.id),
              ).length;
              let incomplete = false;
              const pendingDetail = (
                request: OrchestrationV2RuntimeRequest,
                items: ReadonlyArray<OrchestrationV2TurnItem>,
              ) => {
                const detail = requestDetail(request.id, items);
                // Providers can commit a runtime request before its content item.
                if (
                  request.kind !== "auth_refresh" &&
                  request.kind !== "dynamic_tool_call" &&
                  (request.kind === "user_input" || request.responseCapability.type === "live") &&
                  detail.detail === undefined
                )
                  incomplete = true;
                return detail;
              };
              let omittedRequests = 0;
              let omittedQuestions = 0;
              let executionSettled = !child.providerTurns.some((turn) =>
                ["pending", "running"].includes(turn.status),
              );
              const requests: Array<PeerTaskSnapshot["requests"][number]> = child.runtimeRequests
                .filter((request) => request.status === "pending")
                .map((request) => ({
                  environmentId: pair.childEnvironmentId,
                  threadId: pair.childThreadId,
                  requestId: request.id,
                  revision: revisionById.get(request.id) ?? sequence,
                  kind: request.kind,
                  responseType: request.responseCapability.type,
                  ...pendingDetail(request, child.turnItems),
                }));
              const seen = new Set([pair.childThreadId]);
              const queue = [...child.subagents];
              const executionThreads = [pair.childThreadId];
              const jobRecords = new Map([[pair.childThreadId, child]]);
              for (let index = 0; index < queue.length; index++) {
                if (seen.size >= 256) {
                  incomplete = true;
                  break;
                }
                const task = queue[index]!;
                if (
                  ["pending", "running", "waiting"].includes(task.status) ||
                  task.completionDelivery?.state === "pending" ||
                  task.completionDelivery?.state === "claimed"
                )
                  pendingChildren++;
                if (task.childThreadId === null) {
                  const work = remoteWork(task);
                  if (work !== undefined) {
                    if (work.stopping) executionSettled = false;
                    incomplete ||= work.incomplete;
                    pendingChildren += work.pendingChildren;
                    recoveryWaiting ||= work.recoveryWaiting;
                    if (work.remote.snapshot !== undefined) {
                      const observed = work.remote.snapshot;
                      queuedRuns += observed.queuedRuns;
                      if (!observed.executionSettled) executionSettled = false;
                      requests.push(
                        ...observed.requests.map((request) => ({
                          ...request,
                          route: [
                            {
                              environmentId: work.remote.environmentId,
                              threadId: work.remote.threadId!,
                            },
                            ...(request.route ?? []),
                          ],
                        })),
                      );
                      omittedRequests += Math.max(
                        0,
                        observed.requestCount - observed.requests.length,
                      );
                      omittedQuestions += Math.max(
                        0,
                        observed.pendingQuestions -
                          observed.requests.filter((request) => request.kind === "user_input")
                            .length,
                      );
                    }
                  }
                  continue;
                }
                if (seen.has(task.childThreadId)) continue;
                seen.add(task.childThreadId);
                executionThreads.push(task.childThreadId);
                const nested = yield* threads.getThreadRecords(
                  task.childThreadId,
                  [
                    "runs",
                    "messages",
                    "subagents",
                    "providerThreads",
                    "providerTurns",
                    "runtimeRequests",
                    "turnItems",
                  ],
                  {
                    messageRoles: ["user"],
                    turnItemTypes: requestItemTypes,
                  },
                );
                jobRecords.set(task.childThreadId, nested);
                if (nested.thread.archivedAt !== null || nested.thread.deletedAt !== null) continue;
                const nestedProgress = delegatedTaskProgress(nested);
                queuedRuns += nested.runs.filter(
                  (run) =>
                    run.status === "queued" &&
                    run.queueHeld !== true &&
                    !nested.messages.some(
                      (message) =>
                        message.runId === run.id && message.notification?.source.kind === "monitor",
                    ),
                ).length;
                for (const run of nested.runs) {
                  if (!["completed", "failed", "interrupted", "cancelled"].includes(run.status))
                    continue;
                  const state = yield* recovery.read(task.childThreadId, run.id);
                  if (
                    state.pendingRecovery !== null ||
                    state.decision?.status === "pending" ||
                    restartCutView(run, nested.runs)?.state === "continuation_pending"
                  )
                    recovering.add(run.id);
                }
                const nestedRevisions = yield* sql<{
                  request_id: string;
                  revision: number;
                }>`SELECT CASE WHEN event_type='runtime-request.updated' THEN json_extract(payload_json, '$.id') ELSE json_extract(payload_json, '$.requestId') END AS request_id, MAX(sequence) AS revision FROM ${threadEvents} AND stream_id = ${task.childThreadId} AND sequence <= ${sequence} AND (event_type = 'runtime-request.updated' OR (event_type='turn-item.updated' AND json_extract(payload_json,'$.requestId') IS NOT NULL)) GROUP BY request_id`;
                const nestedRevisionById = new Map(
                  nestedRevisions.map((row) => [row.request_id, row.revision]),
                );
                if (task.result !== null && nestedProgress.state !== "result_available")
                  pendingChildren++;
                if (
                  nested.providerTurns.some((turn) => ["pending", "running"].includes(turn.status))
                )
                  executionSettled = false;
                for (const request of nested.runtimeRequests) {
                  if (request.status === "pending")
                    requests.push({
                      environmentId: pair.childEnvironmentId,
                      threadId: task.childThreadId,
                      requestId: request.id,
                      revision: nestedRevisionById.get(request.id) ?? sequence,
                      kind: request.kind,
                      responseType: request.responseCapability.type,
                      ...pendingDetail(request, nested.turnItems),
                    });
                }
                queue.push(...nested.subagents);
              }
              dependencyThreads = new Set(executionThreads);
              incomplete ||= requests.length + omittedRequests > 100;
              const pendingEffects = yield* sql<{
                count: number;
              }>`SELECT COUNT(*) AS count FROM orchestration_v2_effect_outbox WHERE thread_id IN ${sql.in(executionThreads)} AND status IN ('pending','running') AND effect_type IN ${sql.in(executionEffects)}`;
              recoveryWaiting ||= recovering.size > 0;
              executionSettled =
                executionSettled &&
                pendingEffects[0]?.count === 0 &&
                !incomplete &&
                pendingChildren === 0 &&
                progress.state === "result_available" &&
                !recoveryWaiting;
              const revisionsThrough = yield* sql<{
                sequence: number;
              }>`SELECT COALESCE(MAX(sequence),0) AS sequence FROM ${threadEvents} AND stream_id IN ${sql.in(executionThreads)} AND sequence<=${sequence} AND event_type IN ${sql.in(lifecycleTypes)} AND (event_type!='turn-item.updated' OR json_extract(payload_json,'$.type') IN ${sql.in(requestItemTypes)})`;
              let stopExecution: PeerTaskSnapshot["stopExecution"];
              if (
                (operation.type === "observe" || operation.type === "snapshot") &&
                operation.stopCommandId !== undefined
              ) {
                const receipt = yield* receipts.getByCommandId(operation.stopCommandId);
                if (
                  Option.isNone(receipt) ||
                  receipt.value.threadId !== pair.childThreadId ||
                  receipt.value.commandType !== "thread.stop" ||
                  receipt.value.status !== "accepted"
                )
                  return yield* new OrchestratorMcpFailure({
                    code: "capability_denied",
                    message:
                      "This Stop receipt does not belong to the delegated destination thread.",
                  });
                const prefix = `${operation.stopCommandId}:stop:`;
                const effects = yield* sql<{
                  status: string;
                  effect_id: string;
                }>`SELECT effect_id,status FROM orchestration_v2_effect_outbox WHERE (command_id=${operation.stopCommandId} OR substr(command_id,1,${prefix.length})=${prefix}) AND effect_type IN ${sql.in(executionEffects)}`;
                pendingStopEffectIds = effects
                  .filter((effect) => effect.status === "pending" || effect.status === "running")
                  .map((effect) => effect.effect_id);
                stopExecution = {
                  commandId: operation.stopCommandId,
                  state: effects.some(
                    (effect) => effect.status === "failed" || effect.status === "cancelled",
                  )
                    ? "failed"
                    : effects.some(
                          (effect) => effect.status === "pending" || effect.status === "running",
                        )
                      ? "pending"
                      : effects.length === 0
                        ? "unknown"
                        : "settled",
                };
              }
              const snapshot: PeerTaskSnapshot = {
                sequence: revisionsThrough[0]?.sequence ?? 0,
                observedAt: DateTime.formatIso(yield* DateTime.now),
                title: child.thread.title,
                workState: recoveryWaiting
                  ? "working"
                  : (incomplete || pendingChildren > 0) && progress.state === "result_available"
                    ? "waiting_for_children"
                    : progress.state,
                pendingChildren,
                queuedRuns,
                recoveryWaiting,
                incomplete,
                executionSettled,
                ...(stopExecution === undefined ? {} : { stopExecution }),
                pendingQuestions:
                  requests.filter((request) => request.kind === "user_input").length +
                  omittedQuestions,
                requestCount: requests.length + omittedRequests,
                requests: requests.slice(0, 100),
              };
              if (operation.type === "snapshot") return { type: "snapshot", snapshot } as const;
              if (operation.type === "view") {
                const resource = operation.resource ?? {
                  environmentId: pair.childEnvironmentId,
                  threadId: pair.childThreadId,
                };
                if (
                  resource.environmentId !== pair.childEnvironmentId ||
                  !seen.has(resource.threadId)
                )
                  return yield* new OrchestratorMcpFailure({
                    code: "capability_denied",
                    message:
                      "This resource is outside the delegated job's observed local descendants.",
                  });
                const viewed =
                  resource.threadId === pair.childThreadId
                    ? child
                    : yield* threads.getThreadRecords(resource.threadId, ["messages", "subagents"]);
                if (viewed.thread.deletedAt != null || viewed.thread.archivedAt != null)
                  return yield* new OrchestratorMcpFailure({
                    code: "capability_denied",
                    message: "The selected descendant was retired.",
                  });
                const ordered = viewed.messages.toSorted(
                  (a, b) =>
                    DateTime.toEpochMillis(a.createdAt) - DateTime.toEpochMillis(b.createdAt),
                );
                const messages: Array<{
                  id: string;
                  runId: (typeof ordered)[number]["runId"];
                  role: (typeof ordered)[number]["role"];
                  text: string;
                }> = [];
                let budget = 50_000;
                let index = operation.after;
                let nextTextOffset: number | null = null;
                for (; index < ordered.length && messages.length < 20 && budget > 0; index++) {
                  const message = ordered[index]!;
                  const offset = index === operation.after ? (operation.textOffset ?? 0) : 0;
                  const text = message.text.slice(offset, offset + budget);
                  messages.push({ id: message.id, runId: message.runId, role: message.role, text });
                  budget -= text.length;
                  if (offset + text.length < message.text.length) {
                    nextTextOffset = offset + text.length;
                    break;
                  }
                }
                return {
                  type: "view",
                  view: {
                    taskId: pair.taskId,
                    environmentId: pair.childEnvironmentId,
                    threadId: resource.threadId,
                    snapshot,
                    childrenTruncated: viewed.subagents.length > 100,
                    children: viewed.subagents.slice(0, 100).map((task) => ({
                      taskId: task.id,
                      environmentId: task.remoteChild?.environmentId ?? pair.childEnvironmentId,
                      threadId: task.childThreadId ?? task.remoteChild?.threadId ?? null,
                      title: task.title,
                      status: task.status,
                    })),
                    messages,
                    nextCursor: index < ordered.length ? index : null,
                    nextTextOffset,
                  },
                } as const;
              }
              // Terminal transitions are durable identities. Checkpoint-only rewrites of
              // the same terminal status cannot manufacture another completion.
              const rows = yield* sql<{
                sequence: number;
                run_id: OrchestrationV2Run["id"];
                status: "completed" | "failed" | "cancelled" | "interrupted";
              }>`WITH transitions AS (SELECT sequence,json_extract(payload_json,'$.id') AS run_id,json_extract(payload_json,'$.status') AS status,LAG(json_extract(payload_json,'$.status')) OVER (PARTITION BY json_extract(payload_json,'$.id') ORDER BY sequence) AS previous_status FROM ${threadEvents} AND stream_id=${pair.childThreadId} AND sequence<=${sequence} AND event_type IN ('run.created','run.updated')) SELECT sequence,run_id,status FROM transitions WHERE sequence>${operation.after} AND status IN ('completed','failed','cancelled','interrupted') AND (previous_status IS NULL OR previous_status<>status) ORDER BY sequence LIMIT 32`;

              const resultRun =
                progress.resultRun && monitors.has(progress.resultRun.id)
                  ? delegatedTaskProgress({
                      ...child,
                      runs: child.runs.filter((run) => !monitors.has(run.id)),
                    }).resultRun
                  : progress.resultRun;
              // A new request can already be running while the last settled run is
              // still the only terminal row. Only later lifecycle events can prove that.
              const settledBeforeNextRun = rows.some(
                (row) =>
                  !monitors.has(row.run_id) &&
                  (row.run_id !== resultRun?.id ||
                    (snapshot.workState !== "result_available" &&
                      row.sequence < snapshot.sequence)),
              )
                ? yield* priorSettlements(
                    pair.childThreadId,
                    jobRecords,
                    monitors,
                    recovering,
                    operation.after,
                    sequence,
                  )
                : new Set<string>();
              // A destination Stop can leave the next message held without a peer Stop receipt.
              const interrupted = rows
                .filter((row) => row.status === "interrupted")
                .map((row) => row.run_id);
              if (resultRun?.status === "interrupted" && !interrupted.includes(resultRun.id))
                interrupted.push(resultRun.id);
              const interrupts =
                interrupted.length === 0
                  ? []
                  : (yield* threads.getThreadRecords(pair.childThreadId, ["turnItems"], {
                      turnItemTypes: ["run_interrupt_request"],
                      turnItemRunIds: interrupted,
                    })).turnItems;
              const stoppedFollowUp = (run: OrchestrationV2Run) =>
                run.ordinal > 1 &&
                run.status === "interrupted" &&
                interrupts.some((item) => item.runId === run.id);
              const predecessors = new Set(child.runs.map((run) => run.restartContinuationOfRunId));
              let canPublishLatest =
                snapshot.workState === "result_available" ||
                (resultRun !== undefined && stoppedFollowUp(resultRun));
              let cursor = operation.after;
              let result: PeerTaskResult | undefined;
              for (const row of rows) {
                const run = child.runs.find((run) => run.id === row.run_id);
                if (
                  run === undefined ||
                  monitors.has(run.id) ||
                  predecessors.has(run.id) ||
                  run.status === "rolled_back" ||
                  (run.startedAt === null &&
                    run.ordinal !== 1 &&
                    run.restartContinuationOfRunId === undefined &&
                    run.restartCut === undefined)
                ) {
                  cursor = row.sequence;
                  continue;
                }
                if (!["completed", "failed", "interrupted", "cancelled"].includes(run.status))
                  break;
                const state = yield* recovery.read(pair.childThreadId, run.id);
                if (
                  state.admittedContinuations.some(
                    (entry) => entry.threadId === pair.childThreadId,
                  ) ||
                  (state.decision?.status === "decided" && state.decision.outcome === "retried")
                ) {
                  cursor = row.sequence;
                  continue;
                }
                if (
                  state.pendingRecovery !== null ||
                  state.decision?.status === "pending" ||
                  restartCutView(run, child.runs)?.state === "continuation_pending"
                )
                  break;
                // Until settlement a rollback can still make an earlier run the result.
                // Stop disposes the wake but records its target while descendants wind down.
                if (!settledBeforeNextRun.has(run.id) && !stoppedFollowUp(run)) {
                  if (!canPublishLatest) {
                    if (snapshot.stopExecution === undefined || resultRun === undefined) break;
                    const stopped = yield* sql`SELECT 1 FROM orchestration_events
                      WHERE command_id=${snapshot.stopExecution.commandId} AND stream_id=${pair.childThreadId}
                      AND event_type='turn-item.updated' AND json_extract(payload_json,'$.type')='run_interrupt_request'
                      AND json_extract(payload_json,'$.runId')=${resultRun.id} LIMIT 1`;
                    if (stopped.length === 0) break;
                    canPublishLatest = true;
                  }
                  if (run.id !== resultRun?.id) {
                    cursor = row.sequence;
                    continue;
                  }
                }
                const stored = yield* events
                  .read({
                    threadId: pair.childThreadId,
                    afterSequence: row.sequence - 1,
                    throughSequence: row.sequence,
                    limit: 1,
                  })
                  .pipe(Stream.runHead);
                if (Option.isNone(stored)) return yield* unavailable();
                const text = yield* resultAt(
                  pair.childThreadId,
                  run.id,
                  row.sequence,
                  stored.value.commandId,
                );
                result = {
                  environmentId: pair.childEnvironmentId,
                  threadId: pair.childThreadId,
                  runId: run.id,
                  purposeScope: executionPurposeOf(run).scope,
                  eventId: EventId.make(stored.value.event.id),
                  sequence: row.sequence,
                  status: row.status,
                  text: text.slice(0, 50_000),
                  truncated: text.length > 50_000,
                };
                cursor = row.sequence;
                break;
              }
              if (rows.length === 0) cursor = Math.max(operation.after, rootSequence);
              return {
                type: "observation",
                observation: { cursor, snapshot, ...(result === undefined ? {} : { result }) },
              } as const;
            }),
          );
        let result = yield* read();
        const observedSnapshot =
          result.type === "snapshot"
            ? result.snapshot
            : result.type === "observation"
              ? result.observation.snapshot
              : undefined;
        const sameStopState =
          (operation.type !== "observe" && operation.type !== "snapshot") ||
          operation.stopCommandId === undefined ||
          observedSnapshot?.stopExecution?.state === operation.afterStopExecution;

        if (
          (operation.type === "observe" || operation.type === "snapshot") &&
          operation.wait &&
          sameStopState &&
          ((result.type === "observation" &&
            result.observation.cursor === operation.after &&
            result.observation.result === undefined &&
            operation.type === "observe" &&
            result.observation.snapshot.sequence <= (operation.afterSnapshot ?? operation.after)) ||
            (result.type === "snapshot" && result.snapshot.sequence <= operation.after))
        ) {
          yield* threads
            .streamStoredEventsFrom({
              afterSequence: observedThrough,
            })
            .pipe(
              Stream.filter(
                (stored) =>
                  dependencyThreads.has(stored.event.threadId) &&
                  lifecycleTypeSet.has(stored.event.type) &&
                  (stored.event.type !== "turn-item.updated" ||
                    stored.event.payload.type === "user_input_request" ||
                    stored.event.payload.type === "approval_request"),
              ),
              Stream.runHead,
              Effect.raceFirst(
                changes.pipe(
                  Stream.filter((id) => dependencyThreads.has(id)),
                  Stream.runHead,
                ),
              ),
              Effect.raceFirst(
                pendingStopEffectIds.length === 0
                  ? Effect.never
                  : Effect.forEach(pendingStopEffectIds, (id) => outbox.awaitSettled(id), {
                      concurrency: "unbounded",
                      discard: true,
                    }),
              ),
              Effect.timeoutOption("20 seconds"),
            );
          const current = yield* owned(scope, input);
          if (current.archivedAt !== null || current.deletedAt !== null)
            return typedOutcomes
              ? ({
                  type: "pair_gone",
                  reason: current.deletedAt !== null ? "deleted" : "archived",
                } as const)
              : yield* denied();
          result = yield* read();
        }
        return result;
      }),
    ).pipe(
      Effect.tapError((error) =>
        error._tag === "OrchestratorMcpFailure"
          ? Effect.void
          : Effect.logWarning("Delegated lifecycle read failed", error),
      ),
      Effect.mapError((error) => (error._tag === "OrchestratorMcpFailure" ? error : unavailable())),
    );
  const settled: PeerTaskLifecycle["Service"]["settled"] = (scope, input) =>
    Effect.scoped(
      Effect.gen(function* () {
        if (scope.client?.linked !== true)
          return yield* new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "An authenticated peer is required.",
          });
        const changes = yield* recovery.subscribe;
        const through = yield* events.latestSequence();
        yield* syncDescendantCache(through);
        const active = new Set<NodeId>();
        const watched: Array<{ readonly taskId: NodeId; readonly threads: ReadonlySet<string> }> =
          [];

        for (const { pair, after, afterSnapshot } of input.tasks) {
          const quietThreads = yield* Effect.gen(function* () {
            const child = yield* owned(scope, { ...input, pair });
            if (child.deletedAt !== null || child.archivedAt !== null) return undefined;
            const threadsOfJob = yield* resolveJobThreads(pair.childThreadId);
            if (through <= afterSnapshot && through <= after) return threadsOfJob;
            // As `observe` would answer at once: a later root revision moves its cursor,
            // and a later revision anywhere in the job moves its snapshot.
            const later = yield* sql<{
              sequence: number;
            }>`SELECT sequence FROM ${threadEvents} AND stream_id IN ${sql.in([...threadsOfJob])} AND (sequence>${afterSnapshot} OR (stream_id=${pair.childThreadId} AND sequence>${after})) AND event_type IN ${sql.in(lifecycleTypes)} AND (event_type!='turn-item.updated' OR json_extract(payload_json,'$.type') IN ${sql.in(requestItemTypes)}) LIMIT 1`.pipe(
              NodeSqliteClient.readOnly,
            );
            return later.length > 0 ? undefined : threadsOfJob;
          }).pipe(
            // A job that cannot be watched is named, so its own follower meets the refusal.
            Effect.orElseSucceed(() => undefined),
          );
          if (quietThreads === undefined) active.add(pair.taskId);
          else watched.push({ taskId: pair.taskId, threads: quietThreads });
        }
        if (active.size > 0 || watched.length === 0) return { active: [...active] };
        const ownersByThread = new Map<string, Array<NodeId>>();
        for (const job of watched) {
          for (const threadId of job.threads) {
            let list = ownersByThread.get(threadId);
            if (list === undefined) {
              list = [];
              ownersByThread.set(threadId, list);
            }
            list.push(job.taskId);
          }
        }
        const emptyOwners: ReadonlyArray<NodeId> = [];
        const owners = (threadId: string) => ownersByThread.get(threadId) ?? emptyOwners;
        const woken = yield* threads.streamStoredEventsFrom({ afterSequence: through }).pipe(
          Stream.filter(
            (stored) =>
              lifecycleTypeSet.has(stored.event.type) &&
              (stored.event.type !== "turn-item.updated" ||
                stored.event.payload.type === "user_input_request" ||
                stored.event.payload.type === "approval_request") &&
              owners(stored.event.threadId).length > 0,
          ),
          Stream.runHead,
          Effect.map(Option.map((stored) => owners(stored.event.threadId))),
          Effect.raceFirst(
            changes.pipe(
              Stream.filter((threadId) => owners(threadId).length > 0),
              Stream.runHead,
              Effect.map(Option.map(owners)),
            ),
          ),
          Effect.timeoutOption("20 seconds"),
        );
        return { active: Option.isSome(woken) ? Option.getOrElse(woken.value, () => []) : [] };
      }),
    ).pipe(
      Effect.tapError((error) =>
        error._tag === "OrchestratorMcpFailure"
          ? Effect.void
          : Effect.logWarning("Settled delegated job watch failed", error),
      ),
      Effect.mapError((error) => (error._tag === "OrchestratorMcpFailure" ? error : unavailable())),
    );
  return PeerTaskLifecycle.of({ execute, settled });
});
export const layer = Layer.effect(PeerTaskLifecycle, make).pipe(
  Layer.provide(Layer.merge(Events.layer, Receipts.layer)),
);
