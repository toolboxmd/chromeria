import { CommandId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isDelegatedAppThread,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerSettingsError } from "@t3tools/contracts/settings";
import {
  KEEP_WARM_PING_TEXT,
  keepWarmPingMessageId,
  supportsKeepWarm,
  type KeepWarmMode,
  type KeepWarmStopReason,
} from "@t3tools/contracts/threadIdleMode";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import { isThreadRetired } from "../childThreads/retirement.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { forkParked } from "../serverActivation.ts";
import { ensureCheckSchema } from "../scheduledTaskChecks/store.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { readWightThread } from "../wight/admission.ts";
import {
  makeKeepWarm,
  type DelegatingThread,
  type KeepWarmThread,
  type ScheduledWarmThread,
} from "./keepWarm.ts";

export class KeepWarmUnsupportedError extends Schema.TaggedError<KeepWarmUnsupportedError>()(
  "KeepWarmUnsupportedError",
  { threadId: Schema.String, driver: Schema.NullOr(Schema.String) },
) {
  override get message(): string {
    return "Keep cache warm works only for Claude threads.";
  }
}

type KeepWarmStatus = {
  readonly enabled: boolean;
  readonly stoppedReason?: KeepWarmStopReason;
};

/** A reference so tool fixtures without the runtime read every thread as off. */
export class KeepWarm extends Context.Reference<{
  readonly reconcile: Effect.Effect<void>;
  readonly read: (threadId: ThreadId) => Effect.Effect<KeepWarmStatus, ServerSettingsError>;
  /** Turns keep-warm on (replacing Wight) or off for one thread. */
  readonly set: (
    threadId: ThreadId,
    enabled: boolean,
  ) => Effect.Effect<
    void,
    KeepWarmUnsupportedError | ServerSettingsError | ProjectionStore.ProjectionStoreV2Error
  >;
}>("t3/keepWarm/KeepWarmService/KeepWarm", {
  defaultValue: () => ({
    reconcile: Effect.void,
    read: () => Effect.succeed({ enabled: false }),
    set: () => Effect.die("The keep-warm runtime is not running."),
  }),
}) {}

const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const isoOrNull = (value: DateTime.Utc | null | undefined) =>
  value == null ? null : DateTime.formatIso(value);

/**
 * Turns keep-warm on with a default away cap for a newly created top-level thread on a supported
 * provider. Skips children, delegated threads, unsupported providers, and existing entries.
 */
export const enableDefaultKeepWarm = Effect.fn("KeepWarm.enableDefault")(function* (
  thread: Pick<
    OrchestrationV2ThreadShell,
    "id" | "providerInstanceId" | "lineage" | "delegatedFrom"
  >,
) {
  if (thread.lineage.parentThreadId !== null || isDelegatedAppThread(thread)) return;
  const settings = yield* ServerSettings.ServerSettingsService;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  if ((yield* settings.getSettings).threadIdleModes[thread.id] !== undefined) return;
  const provider = (yield* registry.getProviders).find(
    (entry) => entry.instanceId === thread.providerInstanceId,
  );
  if (!supportsKeepWarm(provider?.driver)) return;
  const enabledAt = iso(yield* Clock.currentTimeMillis);
  yield* settings.updateSettings({
    threadIdleModes: {
      [thread.id]: {
        type: "keepWarm",
        enabledAt,
        hiddenRequestAt: null,
        stopped: null,
      },
    },
  });
});

/** The thread's latest-started request, pings and runs the shell hides included. */
export const readLatestRequest = Effect.fn("KeepWarm.readLatestRequest")(function* (id: ThreadId) {
  const sql = yield* SqlClient.SqlClient;
  const [latest] = yield* sql<{
    readonly requestAt: string | null;
    readonly completedAt: string | null;
    readonly promptId: string | null;
    readonly failureClass: string | null;
  }>`
      SELECT
        coalesce(json_extract(r.payload_json, '$.startedAt'), r.requested_at) AS "requestAt",
        r.completed_at AS "completedAt",
        json_extract(r.payload_json, '$.userMessageId') AS "promptId",
        CASE WHEN r.status = 'failed' THEN (
          SELECT json_extract(i.payload_json, '$.failure.class')
          FROM orchestration_v2_projection_turn_items i
          WHERE i.run_id = r.run_id AND i.type = 'error'
          ORDER BY i.updated_at DESC LIMIT 1
        ) END AS "failureClass"
      FROM (
        -- The executed runs that ended last, through the shell's last-executed index (same
        -- predicate and order). A thread runs one turn at a time, so the latest start is here
        -- even when queued turns started out of ordinal order or were cancelled unstarted.
        SELECT * FROM orchestration_v2_projection_runs
        WHERE thread_id = ${id}
          AND status <> 'queued'
          AND NOT (status = 'cancelled' AND json_extract(payload_json, '$.startedAt') IS NULL)
        ORDER BY (completed_at IS NULL) DESC, completed_at DESC, ordinal DESC, run_id DESC
        LIMIT 20
      ) r
      ORDER BY coalesce(json_extract(r.payload_json, '$.startedAt'), r.requested_at) DESC,
        r.ordinal DESC
      LIMIT 1
    `;
  return latest;
});

/**
 * Threads owning an open app-owned delegated task (delegate_task or Spectrum): unsettled with a
 * live child, or settled with a child working again. Each delegation time is a start that remote
 * observations never move, so the 24-hour cap holds.
 */
export const readDelegatingThreads = Effect.fn("KeepWarm.readDelegatingThreads")(function* (
  threadId?: ThreadId,
) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly id: string; readonly delegatedAt: string }>`
    SELECT open.thread_id AS "id", MAX(open.delegated_at) AS "delegatedAt" FROM (
      SELECT task.thread_id, coalesce(task.started_at, task.updated_at) AS delegated_at
      FROM orchestration_v2_projection_subagents AS task
      LEFT JOIN orchestration_v2_projection_threads AS child
        ON child.thread_id = task.child_thread_id
      -- completed_at is written with the result; checking it first skips parsing settled rows.
      WHERE task.completed_at IS NULL
        AND task.origin = 'app_owned'
        AND json_extract(task.payload_json, '$.result') IS NULL
        AND (
          (child.thread_id IS NOT NULL AND child.deleted_at IS NULL
            AND json_extract(child.payload_json, '$.archivedAt') IS NULL)
          OR (task.child_thread_id IS NULL
            AND json_extract(task.payload_json, '$.remoteChild.threadId') IS NOT NULL
            AND json_extract(task.payload_json, '$.remoteChild.stop') IS NULL
            AND json_extract(task.payload_json, '$.remoteChild.availability') IS NOT 'lost')
        )
      UNION ALL
      SELECT task.thread_id, followup.requested_at
      -- CROSS JOIN keeps SQLite starting from the few live runs, not every task.
      FROM orchestration_v2_projection_runs AS followup
      CROSS JOIN orchestration_v2_projection_subagents AS task
        ON task.subagent_id = json_extract(followup.payload_json, '$.delegatedTaskId')
        AND task.child_thread_id = followup.thread_id
      JOIN orchestration_v2_projection_threads AS child ON child.thread_id = followup.thread_id
      WHERE followup.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
        AND json_extract(followup.payload_json, '$.queueHeld') IS NOT 1
        AND task.origin = 'app_owned'
        AND child.deleted_at IS NULL
        AND json_extract(child.payload_json, '$.archivedAt') IS NULL
        AND (
          json_extract(task.payload_json, '$.completionDelivery.state') IS NOT 'disposed'
          OR json_extract(task.payload_json, '$.completionDelivery.disposedBy') = 'stop'
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_messages AS monitor
          WHERE monitor.message_id = json_extract(followup.payload_json, '$.userMessageId')
            AND json_extract(monitor.payload_json, '$.notification.source.kind') = 'monitor'
        )
      UNION ALL
      -- Same predicate as the remote arm of pendingDelegatedChildQuery, minus lost children.
      SELECT task.thread_id, coalesce(task.started_at, task.updated_at)
      FROM orchestration_v2_projection_subagents AS task
      WHERE task.child_thread_id IS NULL
        AND task.origin = 'app_owned'
        AND json_extract(task.payload_json, '$.result') IS NOT NULL
        AND json_extract(task.payload_json, '$.remoteChild.threadId') IS NOT NULL
        AND json_extract(task.payload_json, '$.remoteChild.stop') IS NULL
        AND json_extract(task.payload_json, '$.remoteChild.availability') IS NOT 'lost'
        AND json_extract(task.payload_json, '$.remoteChild.snapshot.workState')
          IN ('working', 'waiting_for_children')
        AND (
          json_extract(task.payload_json, '$.completionDelivery.state') IS NOT 'disposed'
          OR json_extract(task.payload_json, '$.completionDelivery.disposedBy') = 'stop'
        )
    ) AS open
    ${threadId === undefined ? sql`` : sql`WHERE open.thread_id = ${threadId}`}
    GROUP BY open.thread_id
  `;
  return rows.map((row): DelegatingThread => ({
    id: ThreadId.make(row.id),
    delegatedAt: row.delegatedAt,
  }));
});

/**
 * Threads with an enabled bound non-fresh-session timer scheduled task, and the earliest future
 * run time per thread. Webhook schedules, command tasks (no agent turn to warm) and
 * `fresh_session` / `new_thread` modes are excluded.
 */
export const readScheduledThreads = Effect.fn("KeepWarm.readScheduledThreads")(function* (
  threadId?: ThreadId,
) {
  const sql = yield* SqlClient.SqlClient;
  const now = iso(yield* Clock.currentTimeMillis);
  yield* ensureCheckSchema;
  const rows = yield* sql<{ readonly id: string; readonly nextRunAt: string }>`
    SELECT thread_id AS "id", MIN(next_run_at) AS "nextRunAt"
    FROM scheduled_tasks
    WHERE enabled = 1
      ${threadId === undefined ? sql`` : sql`AND thread_id = ${threadId}`}
      AND thread_id IS NOT NULL
      AND thread_mode = 'continue'
      AND next_run_at IS NOT NULL
      AND next_run_at > ${now}
      AND json_extract(schedule_json, '$.type') <> 'webhook'
      AND coalesce(json_extract(schedule_json, '$.schedule.type'), '') <> 'webhook'
      AND NOT EXISTS (
        SELECT 1 FROM fork_scheduled_task_checks AS state
        WHERE state.task_id = scheduled_tasks.task_id
          -- Stamped states nest the value under $.state.
          AND coalesce(
            json_extract(state.state_json, '$.state.kind'),
            json_extract(state.state_json, '$.kind')
          ) = 'command'
      )
    GROUP BY thread_id
  `;
  return rows.map((row): ScheduledWarmThread => ({
    id: ThreadId.make(row.id),
    nextRunAt: row.nextRunAt,
  }));
});

const make = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const scheduledTasks = yield* Effect.serviceOption(ScheduledTaskService.ScheduledTaskService);

  const readThread = Effect.fn("KeepWarm.readThread")(function* (id: ThreadId) {
    const thread = yield* readWightThread(id).pipe(
      Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    if (thread === undefined) return undefined;
    const latest = yield* readLatestRequest(id).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
    );
    return {
      ...thread,
      latestRunAt: latest?.requestAt ?? null,
      latestRunCompletedAt: latest?.completedAt ?? null,
      shownRunAt: isoOrNull(thread.latestRunStartedAt ?? thread.latestRunRequestedAt),
      latestUserMessageAt: isoOrNull(thread.latestUserAuthoredMessageAt),
      latestRunPromptId: latest?.promptId ?? null,
      latestRunFailureClass: latest?.failureClass ?? null,
    } satisfies KeepWarmThread;
  });

  /**
   * Applied under the settings write lock, only while the entry is still the activation read, so
   * a ping or stop never undoes the user's choice. Only this serialized loop changes an entry.
   */
  const replaceCurrent = Effect.fn("KeepWarm.replaceCurrent")(function* (
    id: ThreadId,
    mode: KeepWarmMode,
    next: KeepWarmMode | null,
  ) {
    yield* settings.updateSettings({
      threadIdleModesIfCurrent: {
        [id]: { expected: { type: "keepWarm", enabledAt: mode.enabledAt }, next },
      },
    });
  });

  const runtime = yield* makeKeepWarm<
    ServerSettingsError | ProjectionStore.ProjectionStoreV2Error | SqlError.SqlError,
    never
  >({
    settings: settings.getSettings,
    providers: registry.getProviders,
    delegating: (id) =>
      readDelegatingThreads(id).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
    scheduled: (id) =>
      readScheduledThreads(id).pipe(Effect.provideService(SqlClient.SqlClient, sql)),
    retired: (id) =>
      isThreadRetired(id).pipe(
        Effect.provideService(ProjectionStore.ProjectionStoreV2, projections),
      ),
    thread: readThread,
    record: replaceCurrent,
    end: Effect.fn("KeepWarm.end")(function* (id, mode, reason) {
      const at = iso(yield* Clock.currentTimeMillis);
      yield* replaceCurrent(
        id,
        mode,
        reason === null ? null : { ...mode, stopped: { at, reason } },
      );
    }),
    ping: Effect.fn("KeepWarm.ping")(function* (thread, mode, dueMs, trigger) {
      const messageId = keepWarmPingMessageId(thread.id, mode, dueMs);
      yield* threads
        .dispatch({
          type: "message.dispatch",
          threadId: thread.id,
          commandId: CommandId.make(`server:${messageId}`),
          messageId: MessageId.make(messageId),
          text: KEEP_WARM_PING_TEXT,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "agent",
          creationSource: "server",
          idleAdmission: {
            mode: "keepWarm",
            latestRunId: thread.latestRunId,
            updatedAt: DateTime.toEpochMillis(thread.updatedAt),
            providerInstanceId: thread.providerInstanceId,
            enabledAt: mode.enabledAt,
            ...(trigger === "switch" ? {} : { trigger }),
          },
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logDebug("Keep-warm ping refused", { threadId: thread.id, cause }),
          ),
        );
    }),
  });
  const reconcileThread = (threadId?: ThreadId) =>
    runtime
      .reconcile(threadId)
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Keep-warm reconciliation failed", { cause }),
        ),
      );

  const set = Effect.fn("KeepWarm.set")(function* (threadId: ThreadId, enabled: boolean) {
    const current = (yield* settings.getSettings).threadIdleModes[threadId];
    if (!enabled) {
      if (current?.type === "keepWarm")
        yield* settings.updateSettings({ threadIdleModes: { [threadId]: null } });
      return;
    }
    if (current?.type === "keepWarm" && current.stopped === null) return;
    const shell = yield* projections.getThreadShell(threadId);
    const provider = (yield* registry.getProviders).find(
      (entry) => entry.instanceId === shell?.providerInstanceId,
    );
    if (!supportsKeepWarm(provider?.driver))
      return yield* new KeepWarmUnsupportedError({
        threadId,
        driver: provider?.driver ?? null,
      });
    const enabledAt = iso(yield* Clock.currentTimeMillis);
    yield* settings.updateSettings({
      threadIdleModes: {
        [threadId]: { type: "keepWarm", enabledAt, hiddenRequestAt: null, stopped: null },
      },
    });
  });

  const read = Effect.fn("KeepWarm.read")(function* (
    threadId: ThreadId,
  ): Effect.fn.Return<KeepWarmStatus, ServerSettingsError> {
    const mode = (yield* settings.getSettings).threadIdleModes[threadId];
    if (mode?.type !== "keepWarm") return { enabled: false };
    return mode.stopped === null
      ? { enabled: true }
      : { enabled: false, stoppedReason: mode.stopped.reason };
  });

  const reconcile = reconcileThread();
  const changes = yield* settings.subscribeChanges;
  yield* forkParked(
    Stream.mergeAll(
      [
        changes.pipe(Stream.map((): ThreadId | undefined => undefined)),
        registry.streamChanges.pipe(Stream.map((): ThreadId | undefined => undefined)),
        ...(Option.isSome(scheduledTasks) && scheduledTasks.value.streamChanges !== undefined
          ? [
              scheduledTasks.value.streamChanges.pipe(
                Stream.map((): ThreadId | undefined => undefined),
              ),
            ]
          : []),
        threads.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "run.updated" ||
              event.type === "run.created" ||
              event.type === "subagent.updated" ||
              event.type === "thread.metadata-updated" ||
              event.type === "thread.archived" ||
              event.type === "thread.deleted" ||
              event.type === "thread.settled" ||
              event.type === "thread.provider-switched" ||
              event.type === "runtime-request.updated",
          ),
          Stream.map((event) => event.threadId),
        ),
      ],
      { concurrency: "unbounded" },
    ).pipe(Stream.runForEach(reconcileThread)),
  );
  yield* forkParked(reconcile);
  return { reconcile, read, set };
});

export const layer = Layer.effect(KeepWarm, make);
