import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { ApplicationProjectEvent } from "@t3tools/contracts/applicationEvent";
import {
  CommandId,
  EventId,
  NodeId,
  ProjectId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import { OrchestrationEffectRequestV2 } from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as ProjectionReplay from "../../testkit/ProjectionReplay.ts";
import { makeThread, threadCreatedEvent } from "../../testkit/PersistenceFixtures.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import { planThreadDeletion } from "../orchestration-v2/ThreadDeletion.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectSettingsOverrideSweep from "../provider/ProjectSettingsOverrideSweep.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";

const layerEventPersistence = EventSink.layer.pipe(
  Layer.provideMerge(
    Layer.merge(
      EventStore.layer,
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
    ),
  ),
);
const layerServices = Layer.mergeAll(
  LegacyV1ThreadImporter.layer.pipe(Layer.provideMerge(layerEventPersistence)),
  ProjectionReplay.layer.pipe(Layer.provide(layerEventPersistence)),
  ProjectStore.layer,
  IdAllocator.layer,
  ThreadCommandExecutor.layer,
  Layer.succeed(WorkspacePaths.WorkspacePaths, {
    normalizeWorkspaceRoot: (workspaceRoot) => Effect.succeed(workspaceRoot),
    resolveRelativePathWithinRoot: ({ workspaceRoot, relativePath }) =>
      Effect.succeed({ absolutePath: `${workspaceRoot}/${relativePath}`, relativePath }),
  }),
).pipe(
  Layer.provideMerge(
    ProjectEnrichmentService.layer.pipe(
      Layer.provide(
        Layer.merge(
          Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
            resolve: () => Effect.succeed(null),
          }),
          Layer.succeed(ProjectFaviconResolver.ProjectFaviconResolver, {
            invalidate: () => Effect.void,
            resolvePath: () => Effect.succeed(null),
          }),
        ),
      ),
    ),
  ),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.provideMerge(NodeCrypto.layerSecureRandom),
);
const layerDatabase = SqlitePersistence.layerMemory.pipe(
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "project-deletion-test-" })),
  Layer.provideMerge(NodeServices.layer),
);
const decodeProjectEvent = Schema.decodeUnknownEffect(ApplicationProjectEvent);
const decodeEffectRequest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationEffectRequestV2),
);

const seedProject = Effect.fn("ProjectDeletionTest.seedProject")(function* (projectId: ProjectId) {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    INSERT INTO projection_projects (
      project_id, title, workspace_root, default_model_selection_json,
      scripts_json, created_at, updated_at, deleted_at
    ) VALUES (
      ${projectId}, 'Deletion test', ${`/work/${projectId}`}, NULL,
      '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL
    )
  `;
});

function nativeThreadCreated(projectId: ProjectId, threadId: ThreadId) {
  return threadCreatedEvent(
    `created:${threadId}`,
    makeThread(threadId, DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"), {
      projectId,
      title: threadId,
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
    }),
  );
}

it.effect("retries a partial project deletion without repeating child events or cleanup", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projectId = ProjectId.make("project:partial-deletion");
    const threadIds = [ThreadId.make("thread:delete-a"), ThreadId.make("thread:delete-b")] as const;
    const commandId = CommandId.make("command:partial-project-delete");
    yield* seedProject(projectId);
    yield* TestClock.setTime(Date.parse("2026-09-04T12:00:00.000Z"));

    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      yield* eventSink.write({
        events: threadIds.map((threadId) => nativeThreadCreated(projectId, threadId)),
      });
      const attempts: ThreadId[] = [];
      const failingEventSink = EventSink.EventSinkV2.of({
        ...eventSink,
        commitCommand: Effect.fn("ProjectDeletionTest.failSecondChild")(function* (
          input: Parameters<EventSink.EventSinkV2Shape["commitCommand"]>[0],
        ) {
          attempts.push(input.threadId);
          if (attempts.length === 2) {
            return yield* new EventSink.EventSinkWriteError({
              commandId: input.commandId,
              eventCount: input.events.length,
              cause: new Error("Injected failure for the second child"),
            });
          }
          return yield* eventSink.commitCommand(input);
        }),
      });
      const service = yield* ProjectService.make.pipe(
        Effect.provideService(EventSink.EventSinkV2, failingEventSink),
      );
      const input = { commandId, projectId, force: true };
      const failure = yield* service.delete(input).pipe(Effect.flip);
      assert.instanceOf(failure, ProjectService.ProjectOperationError);
      if (failure._tag !== "ProjectOperationError") return assert.fail("Expected a child failure");
      assert.equal(failure.operation, "delete-thread");
      assert.lengthOf(attempts, 2);
      const firstThreadId = attempts[0] ?? assert.fail("The first child was not attempted");
      const failedThreadId = attempts[1] ?? assert.fail("The second child was not attempted");
      assert.notEqual(firstThreadId, failedThreadId);
      assert.isTrue(Option.isSome(yield* service.getById(projectId)));
      assert.isNotNull((yield* projections.getThreadProjection(firstThreadId)).thread.deletedAt);
      assert.isNull((yield* projections.getThreadProjection(failedThreadId)).thread.deletedAt);

      const readDeletions = sql<{
        readonly sequence: number;
        readonly stream_id: string;
        readonly command_id: string;
        readonly event_type: string;
      }>`
        SELECT sequence, stream_id, command_id, event_type
        FROM orchestration_events
        WHERE event_type IN ('thread.deleted', 'project.deleted')
          AND stream_id IN (${threadIds[0]}, ${threadIds[1]}, ${projectId})
        ORDER BY sequence ASC
      `;
      const readCleanup = sql<{
        readonly effect_id: string;
        readonly thread_id: string;
        readonly command_id: string;
        readonly effect_type: string;
      }>`
        SELECT effect_id, thread_id, command_id, effect_type
        FROM orchestration_v2_effect_outbox
        WHERE thread_id IN (${threadIds[0]}, ${threadIds[1]})
        ORDER BY effect_id ASC
      `;
      const partialEvents = yield* readDeletions;
      const partialCleanup = yield* readCleanup;
      assert.lengthOf(partialEvents, 1);
      assert.equal(partialEvents[0]?.stream_id, firstThreadId);
      assert.equal(partialEvents[0]?.event_type, "thread.deleted");
      assert.deepEqual(
        partialCleanup.map((effect) => [effect.thread_id, effect.effect_type]),
        [
          [firstThreadId, "preview.cleanup"],
          [firstThreadId, "scheduled-tasks.cleanup"],
          [firstThreadId, "terminal.cleanup"],
          [firstThreadId, "thread-content.purge"],
        ],
      );

      const deletedProject = yield* service.delete(input);
      assert.isNotNull(deletedProject.deletedAt);
      assert.isTrue(Option.isNone(yield* service.getById(projectId)));
      assert.deepEqual(attempts, [firstThreadId, failedThreadId, failedThreadId]);
      for (const threadId of threadIds) {
        assert.isNotNull((yield* projections.getThreadProjection(threadId)).thread.deletedAt);
      }
      const finalEvents = yield* readDeletions;
      assert.deepEqual(
        finalEvents.map((event) => [event.stream_id, event.event_type]),
        [
          [firstThreadId, "thread.deleted"],
          [failedThreadId, "thread.deleted"],
          [projectId, "project.deleted"],
        ],
      );
      assert.deepEqual(finalEvents[0], partialEvents[0]);
      assert.equal(finalEvents[2]?.command_id, commandId);
      const finalCleanup = yield* readCleanup;
      assert.lengthOf(finalCleanup, 8);
      assert.deepEqual(
        finalCleanup.filter((effect) => effect.thread_id === firstThreadId),
        partialCleanup,
      );
      for (const threadId of threadIds) {
        const expectedCommandId = `${commandId}:delete-thread:${threadId}`;
        assert.deepEqual(
          finalCleanup.filter((effect) => effect.thread_id === threadId),
          [
            {
              effect_id: `effect:${expectedCommandId}:preview.cleanup`,
              thread_id: threadId,
              command_id: expectedCommandId,
              effect_type: "preview.cleanup",
            },
            {
              effect_id: `effect:${expectedCommandId}:scheduled-tasks.cleanup`,
              thread_id: threadId,
              command_id: expectedCommandId,
              effect_type: "scheduled-tasks.cleanup",
            },
            {
              effect_id: `effect:${expectedCommandId}:terminal.cleanup`,
              thread_id: threadId,
              command_id: expectedCommandId,
              effect_type: "terminal.cleanup",
            },
            {
              effect_id: `effect:${expectedCommandId}:thread-content.purge`,
              thread_id: threadId,
              command_id: expectedCommandId,
              effect_type: "thread-content.purge",
            },
          ],
        );
      }
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect(
  "hydrates a migrated transcript before deleting its project and cleaning attachments",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projectId = ProjectId.make("project:legacy-deletion");
      const threadId = ThreadId.make("thread:legacy-deletion");
      const commandId = CommandId.make("command:legacy-project-delete");
      yield* seedProject(projectId);
      yield* sql`
      INSERT INTO projection_threads (
        thread_id, project_id, title, model_selection_json,
        runtime_mode, interaction_mode, branch, worktree_path, latest_turn_id,
        created_at, updated_at, archived_at, deleted_at
      ) VALUES (
        ${threadId}, ${projectId}, 'Legacy thread', '{"instanceId":"codex","model":"gpt-5.4"}',
        'full-access', 'default', NULL, NULL, NULL,
        '2026-01-01T00:00:00.000Z', '2026-01-04T00:00:00.000Z', NULL, NULL
      )
    `;
      yield* sql`
      INSERT INTO projection_thread_messages (
        message_id, thread_id, turn_id, role, text, attachments_json,
        is_streaming, created_at, updated_at
      ) VALUES
        (
          'message:legacy-delete:1', ${threadId}, NULL, 'user', 'First question with screenshot',
          '[{"type":"image","id":"legacy_screenshot","name":"screenshot.png","mimeType":"image/png","sizeBytes":128}]',
          0, '2026-01-01T01:00:00.000Z', '2026-01-01T01:00:00.000Z'
        ),
        (
          'message:legacy-delete:2', ${threadId}, NULL, 'assistant', 'First answer', '[]',
          0, '2026-01-02T01:00:00.000Z', '2026-01-02T01:00:00.000Z'
        ),
        (
          'message:legacy-delete:3', ${threadId}, NULL, 'user', 'Follow-up question', '[]',
          0, '2026-01-03T01:00:00.000Z', '2026-01-03T01:00:00.000Z'
        ),
        (
          'message:legacy-delete:4', ${threadId}, NULL, 'assistant', 'Follow-up answer', '[]',
          0, '2026-01-04T01:00:00.000Z', '2026-01-04T01:00:00.000Z'
        )
    `;
      yield* TestClock.setTime(Date.parse("2026-09-04T12:00:00.000Z"));

      yield* Effect.gen(function* () {
        const importer = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
        const maintenance = yield* ProjectionReplay.ProjectionReplay;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const service = yield* ProjectService.make;
        assert.deepEqual(yield* importer.reconcileShells, {
          importedThreadCount: 1,
          importedMessageCount: 2,
        });
        assert.equal(yield* importer.pendingThreadCount, 1);
        assert.isTrue((yield* maintenance.rebuild).valid);
        const shellProjection = yield* projections.getThreadProjection(threadId);
        assert.deepEqual(
          shellProjection.messages.map((message) => message.id),
          ["message:legacy-delete:3", "message:legacy-delete:4"],
        );
        assert.deepEqual(
          shellProjection.messages.flatMap((message) => message.attachments),
          [],
        );

        const deletedProject = yield* service.delete({ commandId, projectId, force: true });
        assert.isNotNull(deletedProject.deletedAt);
        assert.isTrue(Option.isNone(yield* service.getById(projectId)));
        const projection = yield* projections.getThreadProjection(threadId);
        assert.isNotNull(projection.thread.deletedAt);
        assert.lengthOf(projection.messages, 4);
        assert.equal(yield* importer.pendingThreadCount, 0);
        const rows = yield* sql<{
          readonly v2_deleted_at: string | null;
          readonly project_deleted_at: string | null;
        }>`
        SELECT v2.deleted_at AS v2_deleted_at,
          project.deleted_at AS project_deleted_at
        FROM orchestration_v2_projection_threads AS v2
        JOIN projection_projects AS project ON project.project_id = v2.project_id
        WHERE v2.thread_id = ${threadId}
      `;
        assert.lengthOf(rows, 1);
        assert.isNotNull(rows[0]?.v2_deleted_at);
        assert.isNotNull(rows[0]?.project_deleted_at);
        const legacyEvents = yield* sql`
          SELECT sequence FROM orchestration_events
          WHERE application_event_version = 1 AND stream_id = ${threadId}
        `;
        assert.deepEqual(legacyEvents, []);

        const cleanup = yield* sql<{
          readonly command_id: string;
          readonly payload_json: string;
          readonly status: string;
        }>`
        SELECT command_id, payload_json, status
        FROM orchestration_v2_effect_outbox
        WHERE thread_id = ${threadId} AND effect_type = 'attachment.cleanup'
      `;
        assert.lengthOf(cleanup, 1);
        assert.equal(cleanup[0]?.command_id, `${commandId}:delete-thread:${threadId}`);
        assert.equal(cleanup[0]?.status, "pending");
        const request = yield* decodeEffectRequest(cleanup[0]?.payload_json);
        assert.deepEqual(request, {
          type: "attachment.cleanup",
          attachmentIds: ["legacy_screenshot"],
        });
      }).pipe(Effect.provide(layerServices));
    }).pipe(Effect.provide(layerDatabase)),
);

it.effect("deletes a project without force once its imported threads were deleted in V2", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projectId = ProjectId.make("project:imported-emptied");
    const threadId = ThreadId.make("thread:imported-emptied");
    yield* seedProject(projectId);
    yield* sql`
      INSERT INTO projection_threads (
        thread_id, project_id, title, model_selection_json,
        runtime_mode, interaction_mode, branch, worktree_path, latest_turn_id,
        created_at, updated_at, archived_at, deleted_at
      ) VALUES (
        ${threadId}, ${projectId}, 'Imported thread', '{"instanceId":"codex","model":"gpt-5.4"}',
        'full-access', 'default', NULL, NULL, NULL,
        '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL, NULL
      )
    `;
    yield* TestClock.setTime(Date.parse("2026-09-04T12:00:00.000Z"));

    yield* Effect.gen(function* () {
      const importer = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const eventSink = yield* EventSink.EventSinkV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      const service = yield* ProjectService.make;
      yield* importer.reconcileShells;
      const early = yield* service
        .delete({ commandId: CommandId.make("command:emptied:early"), projectId })
        .pipe(Effect.flip);
      assert.equal(early._tag, "ProjectNotEmptyError");

      yield* importer.ensureTranscript(threadId);
      const command = {
        type: "thread.delete" as const,
        commandId: CommandId.make("command:emptied:thread-delete"),
        threadId,
      };
      const now = yield* DateTime.now;
      const plan = yield* planThreadDeletion({
        command,
        projection: yield* projections.getThreadRecords(threadId, [
          "runs",
          "attempts",
          "nodes",
          "providerTurns",
          "runtimeRequests",
          "subagents",
          "providerSessions",
          "providerThreads",
        ]),
        attachmentIds: [],
        now,
        idAllocator,
      });
      yield* eventSink.commitCommand({
        commandId: command.commandId,
        commandType: command.type,
        threadId,
        acceptedAt: now,
        events: plan.events,
        effects: plan.effects,
      });
      const legacy = yield* sql<{ readonly deleted_at: string | null }>`
        SELECT deleted_at FROM projection_threads WHERE thread_id = ${threadId}
      `;
      assert.deepEqual(legacy, [{ deleted_at: null }]);

      const deleted = yield* service.delete({
        commandId: CommandId.make("command:emptied:project-delete"),
        projectId,
      });
      assert.isNotNull(deleted.deletedAt);
      assert.isTrue(Option.isNone(yield* service.getById(projectId)));
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect.each([
  { policy: "no", worktreeCleanup: undefined },
  { policy: "its off", worktreeCleanup: { mode: "off" } as const },
])(
  "clears a deleted project's settings overrides, keeping $policy worktree cleanup policy, so a machine-disabled instance cannot stay alive",
  ({ worktreeCleanup }) =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:overrides-cleanup");
      const instanceId = ProviderInstanceId.make("codex_work");
      yield* seedProject(projectId);

      yield* Effect.gen(function* () {
        const service = yield* ProjectService.make;
        const serverSettings = yield* ServerSettings.ServerSettingsService;
        yield* serverSettings.updateSettings({
          projectSettingsOverrides: {
            [projectId]: {
              providerInstances: { [instanceId]: { enabled: true } },
              defaultAutoPull: true,
              ...(worktreeCleanup === undefined ? {} : { worktreeCleanup }),
            },
          },
        });

        yield* service.delete({
          commandId: CommandId.make("command:overrides-cleanup:project-delete"),
          projectId,
        });

        const entry = (yield* serverSettings.getSettings).projectSettingsOverrides[projectId];
        if (worktreeCleanup === undefined) {
          assert.isUndefined(entry);
        } else {
          assert.deepStrictEqual(entry, { worktreeCleanup, providerInstances: {} });
        }

        const liveProjectId = ProjectId.make("project:still-live");
        const missingProjectId = ProjectId.make("project:missing");
        yield* seedProject(liveProjectId);
        // Older deletions or interrupted best-effort cleanup can leave the original overrides on restart.
        yield* serverSettings.updateSettings({
          projectSettingsOverrides: {
            [projectId]: {
              providerInstances: { [instanceId]: { enabled: true } },
              defaultAutoPull: true,
              ...(worktreeCleanup === undefined ? {} : { worktreeCleanup }),
            },
            [liveProjectId]: { defaultAutoPull: true },
            [missingProjectId]: { worktreeCleanup: { mode: "off" } },
          },
        });
        yield* ProjectSettingsOverrideSweep.sweep;
        assert.deepStrictEqual((yield* serverSettings.getSettings).projectSettingsOverrides, {
          [liveProjectId]: { defaultAutoPull: true },
          ...(worktreeCleanup === undefined
            ? {}
            : { [projectId]: { worktreeCleanup, providerInstances: {} } }),
        });
      }).pipe(Effect.provide(layerServices));
    }).pipe(Effect.provide(layerDatabase)),
);

it.effect("force-deletes a project without reading its threads' finished-run history", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projectId = ProjectId.make("project:bounded-force-delete");
    const threadId = ThreadId.make("thread:bounded-force-delete");
    const requestId = RuntimeRequestId.make("request:bounded-force-delete:pending");
    const createdAt = DateTime.makeUnsafe("2026-01-01T00:00:00.000Z");
    yield* seedProject(projectId);

    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const service = yield* ProjectService.make;
      yield* eventSink.write({
        events: [
          nativeThreadCreated(projectId, threadId),
          {
            id: EventId.make("event:bounded-force-delete:pending-request"),
            type: "runtime-request.updated",
            threadId,
            nodeId: NodeId.make("old-node"),
            occurredAt: createdAt,
            payload: {
              id: requestId,
              nodeId: NodeId.make("old-node"),
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "user_input",
              status: "pending",
              responseCapability: { type: "message" },
              createdAt,
              resolvedAt: null,
            },
          },
        ],
      });
      // Rows of a long-finished run and a resolved request; reading them fails, so a bounded delete never does.
      yield* sql`INSERT INTO orchestration_v2_projection_run_attempts
        (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider,
          provider_thread_id, status, payload_json)
        VALUES ('obsolete-attempt', ${threadId}, 'old-run', 1, 'old-node', 'codex',
          'old-provider-thread', 'completed', '{"obsolete":true}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_nodes
        (node_id, thread_id, run_id, root_node_id, kind, status, payload_json)
        VALUES ('obsolete-tool-call', ${threadId}, 'old-run', 'old-node', 'tool_call',
          'completed', '{"obsolete":true}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_runtime_requests
        (runtime_request_id, thread_id, node_id, kind, status, created_at, resolved_at,
          payload_json)
        VALUES ('obsolete-resolved-request', ${threadId}, 'old-node', 'user_input', 'resolved',
          '2026-01-01T00:01:00.000Z', '2026-01-01T00:02:00.000Z', '{"obsolete":true}')`;

      yield* service.delete({
        commandId: CommandId.make("command:bounded-force-delete"),
        projectId,
        force: true,
      });
      assert.isTrue(Option.isNone(yield* service.getById(projectId)));
      assert.isNotNull((yield* projections.getThread(threadId)).deletedAt);
      const { runtimeRequests } = yield* projections.getThreadRecords(
        threadId,
        ["runtimeRequests"],
        { runtimeRequestStatuses: ["cancelled"] },
      );
      assert.deepEqual(
        runtimeRequests.map((request) => request.id),
        [requestId],
      );
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect("force-delete refuses threads that changed after the confirm's snapshot", () =>
  Effect.gen(function* () {
    const projectId = ProjectId.make("project:expected-threads");
    const shown = ThreadId.make("thread:expected-shown");
    const older = ThreadId.make("thread:expected-older-settled");
    const added = ThreadId.make("thread:expected-added-backdated");
    yield* seedProject(projectId);
    yield* TestClock.setTime(Date.parse("2026-09-04T12:00:00.000Z"));

    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const service = yield* ProjectService.make;
      // An imported session arrives settled at its old time, like a thread a shell leaves out.
      const settled = (threadId: ThreadId, settledAt: string) => {
        const event = nativeThreadCreated(projectId, threadId);
        return {
          ...event,
          payload: {
            ...event.payload,
            settledOverride: "settled" as const,
            settledAt: DateTime.makeUnsafe(settledAt),
          },
        };
      };
      yield* eventSink.write({
        events: [nativeThreadCreated(projectId, shown), settled(older, "2026-01-02T00:00:00.000Z")],
      });
      const confirmedAt = yield* eventSink.latestSequence();
      yield* eventSink.write({ events: [settled(added, "2026-01-03T00:00:00.000Z")] });

      const refused = yield* service
        .delete({
          commandId: CommandId.make("command:expected-threads:stale"),
          projectId,
          force: true,
          expectedThreadIds: [shown],
          snapshotSequence: confirmedAt,
        })
        .pipe(Effect.flip);
      assert.equal(refused._tag, "ProjectInvalidError");
      assert.isTrue(Option.isSome(yield* service.getById(projectId)));
      for (const threadId of [shown, older, added]) {
        assert.isNull((yield* projections.getThread(threadId)).deletedAt);
      }

      yield* service.delete({
        commandId: CommandId.make("command:expected-threads:current"),
        projectId,
        force: true,
        expectedThreadIds: [shown],
        snapshotSequence: yield* eventSink.latestSequence(),
      });
      assert.isTrue(Option.isNone(yield* service.getById(projectId)));
      for (const threadId of [shown, older, added]) {
        assert.isNotNull((yield* projections.getThread(threadId)).deletedAt);
      }
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect("restores a deleted project and chosen threads through events a replay keeps", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const projectId = ProjectId.make("project:restore");
    const kept = ThreadId.make("thread:restore-kept");
    const probe = ThreadId.make("thread:restore-probe");
    yield* TestClock.setTime(Date.parse("2026-11-13T19:22:20.000Z"));

    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projects = yield* ProjectStore.ProjectStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const maintenance = yield* ProjectionReplay.ProjectionReplay;
      const service = yield* ProjectService.make;
      yield* service.create({
        commandId: CommandId.make("command:restore-create"),
        projectId,
        title: "No project",
        workspaceRoot: "/work/scratch",
      });
      yield* eventSink.write({
        events: [kept, probe].map((threadId) => nativeThreadCreated(projectId, threadId)),
      });
      yield* service.delete({
        commandId: CommandId.make("command:restore-delete"),
        projectId,
        force: true,
      });
      assert.isTrue(Option.isNone(yield* service.getById(projectId)));

      // Bring back the project and the user's thread, but not the probe.
      const input = {
        commandId: CommandId.make("command:restore"),
        projectId,
        threadIds: [kept],
      };
      const restored = yield* service.restore(input);
      assert.isNull(restored.deletedAt);
      const isDeleted = (threadId: ThreadId) =>
        projections
          .getThreadProjection(threadId)
          .pipe(Effect.map(({ thread }) => thread.deletedAt !== null));
      assert.isFalse(yield* isDeleted(kept));
      assert.isTrue(yield* isDeleted(probe));

      const countEvents = sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_events
      `.pipe(Effect.map((rows) => rows[0]?.count));
      const eventCount = yield* countEvents;
      yield* service.restore(input);
      yield* service.restore({ ...input, commandId: CommandId.make("command:restore-again") });
      assert.equal(yield* countEvents, eventCount);

      assert.isTrue((yield* maintenance.rebuild).valid);
      assert.isFalse(yield* isDeleted(kept));
      assert.isTrue(yield* isDeleted(probe));
      const projectEvents = yield* sql<{
        readonly sequence: number;
        readonly eventId: string;
        readonly type: string;
        readonly aggregateId: string;
        readonly occurredAt: string;
        readonly commandId: string | null;
        readonly payload: string;
        readonly metadata: string;
      }>`
        SELECT sequence, event_id AS "eventId", event_type AS "type", stream_id AS "aggregateId",
          occurred_at AS "occurredAt", command_id AS "commandId", payload_json AS "payload",
          metadata_json AS "metadata"
        FROM orchestration_events
        WHERE aggregate_kind = 'project' AND stream_id = ${projectId}
        ORDER BY sequence ASC
      `;
      assert.deepEqual(
        projectEvents.map((event) => event.type),
        ["project.created", "project.deleted", "project.restored"],
      );
      yield* sql`DELETE FROM projection_projects WHERE project_id = ${projectId}`;
      for (const event of projectEvents) {
        yield* projects.apply(
          yield* decodeProjectEvent({
            ...event,
            aggregateKind: "project",
            causationEventId: null,
            correlationId: event.commandId,
            payload: JSON.parse(event.payload),
            metadata: JSON.parse(event.metadata),
          }),
        );
      }
      assert.isTrue(Option.isSome(yield* service.getById(projectId)));
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);

it.effect(
  "an agent's force delete refuses, from the cascade's own snapshot, threads it did not start",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projectId = ProjectId.make("project:agent-delete");
      const caller = ThreadId.make("thread:agent-caller");
      const child = ThreadId.make("thread:agent-child");
      const user = ThreadId.make("thread:user-owned");
      yield* seedProject(projectId);
      yield* TestClock.setTime(Date.parse("2026-11-13T19:22:20.000Z"));

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const service = yield* ProjectService.make;
        const childCreated = nativeThreadCreated(projectId, child);
        yield* eventSink.write({
          events: [
            nativeThreadCreated(projectId, caller),
            {
              ...childCreated,
              payload: {
                ...childCreated.payload,
                lineage: {
                  parentThreadId: caller,
                  relationshipToParent: "subagent",
                  rootThreadId: caller,
                },
              },
            },
            nativeThreadCreated(projectId, user),
          ],
        });
        const countDeletions = sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM orchestration_events
        WHERE event_type IN ('thread.deleted', 'project.deleted')
      `.pipe(Effect.map((rows) => rows[0]?.count));
        const requester = { kind: "agent" as const, threadId: caller };

        const refused = yield* service
          .delete({
            commandId: CommandId.make("command:agent-delete"),
            projectId,
            force: true,
            requester,
          })
          .pipe(Effect.flip);
        assert.instanceOf(refused, ProjectService.ProjectHasOtherThreadsError);
        assert.equal(yield* countDeletions, 0);
        // An agent with no calling thread owns nothing here.
        const anonymous = yield* service
          .delete({
            commandId: CommandId.make("command:anonymous-delete"),
            projectId,
            force: true,
            requester: { kind: "agent", threadId: undefined },
          })
          .pipe(Effect.flip);
        assert.instanceOf(anonymous, ProjectService.ProjectHasOtherThreadsError);
        assert.equal(yield* countDeletions, 0);

        // A person removes the user's thread; the agent may then delete its own project.
        yield* service
          .delete({ commandId: CommandId.make("command:person-delete"), projectId, force: true })
          .pipe(Effect.asVoid);
        assert.equal(yield* countDeletions, 4);
      }).pipe(Effect.provide(layerServices));
    }).pipe(Effect.provide(layerDatabase)),
);

it.effect("deleting a project keeps a subagent that works in another project", () =>
  Effect.gen(function* () {
    const home = ProjectId.make("project:cross-home");
    const away = ProjectId.make("project:cross-away");
    const parent = ThreadId.make("thread:cross-parent");
    const beside = ThreadId.make("thread:cross-beside");
    const elsewhere = ThreadId.make("thread:cross-elsewhere");
    yield* seedProject(home);
    yield* seedProject(away);
    yield* Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const service = yield* ProjectService.make;
      const childOf = (projectId: ProjectId, threadId: ThreadId) => {
        const created = nativeThreadCreated(projectId, threadId);
        return {
          ...created,
          payload: {
            ...created.payload,
            lineage: {
              parentThreadId: parent,
              relationshipToParent: "subagent" as const,
              rootThreadId: parent,
            },
          },
        };
      };
      yield* eventSink.write({
        events: [
          nativeThreadCreated(home, parent),
          childOf(home, beside),
          childOf(away, elsewhere),
        ],
      });
      yield* service.delete({
        commandId: CommandId.make("command:cross-delete"),
        projectId: home,
        force: true,
      });
      const alive = (id: ThreadId) =>
        projections.findThread(id).pipe(Effect.map((thread) => thread?.deletedAt === null));
      assert.isFalse(yield* alive(parent));
      assert.isFalse(yield* alive(beside));
      assert.isTrue(yield* alive(elsewhere));
    }).pipe(Effect.provide(layerServices));
  }).pipe(Effect.provide(layerDatabase)),
);
