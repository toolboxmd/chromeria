import { V2DatabaseImportError } from "./initializeV2Database.ts";
// oxlint-disable effecttsgo/node-builtin-import -- Fixtures stage legacy SQLite files directly and hash their contents.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeCrypto from "node:crypto";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import { runMigrations } from "./Migrations.ts";
import {
  runForkV1Backfills,
  ForkV1BackfillStepError,
  type ForkV1Backfill,
} from "./forkV1Backfills.ts";
import { dropUnusedV1Projections, UNUSED_V1_PROJECTION_TABLES } from "./forkV1Migrations.ts";
import { forkV1SnapshotLayer, vacuumForkV1Snapshot } from "./forkV1Snapshot.testFixtures.ts";

const encodePrivateRow = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const retainedTables = ["projection_thread_messages", "projection_thread_pull_requests"] as const;

/** Digest private copied data without exposing transcript or payload contents. */
function retainedSnapshot(snapshotPath: string) {
  const database = new NodeSqlite.DatabaseSync(snapshotPath, { readOnly: true });
  try {
    return retainedTables.map((name) => {
      const schemas = database
        .prepare("SELECT type, name, sql FROM sqlite_master WHERE tbl_name = ? ORDER BY type, name")
        .all(name);
      const digest = NodeCrypto.createHash("sha256");
      let rows = 0;
      if (schemas.some((schema) => schema.type === "table")) {
        for (const row of database.prepare(`SELECT * FROM ${name} ORDER BY rowid`).iterate()) {
          digest.update(encodePrivateRow(row));
          digest.update("\n");
          rows++;
        }
      }
      return { name, schemas, rows, sha256: digest.digest("hex") };
    });
  } finally {
    database.close();
  }
}

it.effect(
  "recovers partial backfill failure and repeats after importing shells without transcripts",
  () =>
    Effect.gen(function* () {
      const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-backfill-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
      );
      const sourcePath = NodePath.join(directory, "state.sqlite");
      const snapshotPath = NodePath.join(directory, "chromeria-v2.sqlite");
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: 52 });
        yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
        VALUES ('project', 'Project', '/tmp/project', '[]', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
        yield* sql`INSERT INTO projection_threads (thread_id, project_id, title, model_selection_json, runtime_mode, interaction_mode, created_at, updated_at)
        VALUES ('legacy', 'project', 'Legacy', '{"instanceId":"codex","model":"gpt-5.4"}', 'full-access', 'default', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
        yield* sql`INSERT INTO projection_thread_messages (message_id, thread_id, role, text, is_streaming, created_at, updated_at)
        VALUES ('message', 'legacy', 'user', 'Private transcript', 0, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')`;
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: sourcePath })));
      const original = NodeFS.readFileSync(sourcePath);
      yield* Effect.promise(() =>
        vacuumForkV1Snapshot({ sourcePath, destinationPath: snapshotPath }),
      );
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const importer = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
        yield* importer.reconcileShells;
        yield* sql`CREATE TABLE fork_test_backfill (id TEXT PRIMARY KEY)`;
        let fail = true;
        const backfills: ReadonlyArray<ForkV1Backfill> = [
          {
            id: "first",
            run: sql`INSERT OR IGNORE INTO fork_test_backfill (id)
            SELECT thread_id FROM orchestration_v2_legacy_imports`.pipe(Effect.asVoid),
          },
          {
            id: "second",
            run: Effect.gen(function* () {
              if (fail) return yield* new ForkV1BackfillStepError({ backfillId: "second" });
              yield* sql`INSERT OR IGNORE INTO fork_test_backfill (id) VALUES ('second')`;
            }),
          },
          {
            id: "last",
            run: sql`INSERT OR IGNORE INTO fork_test_backfill (id) VALUES ('last')`.pipe(
              Effect.asVoid,
            ),
          },
        ];
        const failed = yield* runForkV1Backfills(backfills).pipe(Effect.exit);
        assert.isTrue(Exit.isFailure(failed));
        if (Exit.isFailure(failed)) {
          assert.include(String(failed.cause), "second");
          assert.notInclude(String(failed.cause), "partial failure");
        }
        assert.deepEqual(yield* sql`SELECT id FROM fork_test_backfill ORDER BY id`, [
          { id: "legacy" },
        ]);
        assert.deepEqual(
          yield* sql`SELECT transcript_imported_at FROM orchestration_v2_legacy_imports`,
          [{ transcript_imported_at: null }],
        );
        fail = false;
        yield* runForkV1Backfills(backfills);
        yield* importer.reconcileShells;
        yield* runForkV1Backfills(backfills);
        assert.deepEqual(yield* sql`SELECT id FROM fork_test_backfill ORDER BY id`, [
          { id: "last" },
          { id: "legacy" },
          { id: "second" },
        ]);
        yield* importer.importPendingTranscripts;
        assert.deepEqual(
          yield* sql`SELECT imported_message_count FROM orchestration_v2_legacy_imports`,
          [{ imported_message_count: 1 }],
        );
      }).pipe(Effect.provide(forkV1SnapshotLayer(snapshotPath)));
      assert.deepEqual(NodeFS.readFileSync(sourcePath), original);
      const overwrite = yield* Effect.tryPromise({
        try: () => vacuumForkV1Snapshot({ sourcePath, destinationPath: snapshotPath }),
        catch: (cause) =>
          new V2DatabaseImportError({ sourcePath, destinationPath: snapshotPath, cause }),
      }).pipe(Effect.exit);
      assert.isTrue(Exit.isFailure(overwrite));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const realSource = process.env.CHROMERIA_V1_SNAPSHOT_SOURCE;
it.effect.skipIf(!realSource)("imports a read-only VACUUM INTO snapshot of real V1 data", () =>
  Effect.gen(function* () {
    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "chromeria-real-import-"));
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
    );
    const snapshotPath = NodePath.join(directory, "chromeria-v2.sqlite");
    yield* Effect.promise(() =>
      vacuumForkV1Snapshot({ sourcePath: realSource!, destinationPath: snapshotPath }),
    );
    const messagesAndLinks = () =>
      retainedSnapshot(snapshotPath)
        .slice(-2)
        .map(({ name, rows, sha256 }) => ({ name, rows, sha256 }));
    const sourceMessagesAndLinks = messagesAndLinks();
    yield* runMigrations({ toMigrationInclusive: 62 }).pipe(
      Effect.provide(NodeSqliteClient.layer({ filename: snapshotPath })),
    );
    const before63 = retainedSnapshot(snapshotPath);
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const importer = yield* LegacyV1ThreadImporter.LegacyV1ThreadImporter;
      const pending = yield* importer.pendingThreadCount;
      assert.isAbove(pending, 0);
      const result = yield* importer.reconcileShells;
      assert.equal(result.importedThreadCount, pending);
      // Exercise registered feature backfills during the same shell-only phase
      // as startup, before transcript import or the idempotence baseline.
      yield* runForkV1Backfills();
      yield* runForkV1Backfills([
        {
          id: "snapshot-shell-proof",
          run: Effect.gen(function* () {
            const missingShells = yield* sql`SELECT thread_id FROM projection_threads AS thread
              WHERE NOT EXISTS (
                SELECT 1 FROM orchestration_events AS event
                WHERE event.application_event_version = 2
                  AND event.aggregate_kind = 'thread'
                  AND event.stream_id = thread.thread_id
                  AND event.event_type = 'thread.created'
              )`;
            assert.lengthOf(missingShells, 0);
            const hydrated = yield* sql`SELECT thread_id FROM orchestration_v2_legacy_imports
              WHERE transcript_imported_at IS NOT NULL`;
            assert.lengthOf(hydrated, 0);
            const shells = yield* sql<{ count: number }>`SELECT COUNT(*) AS count
              FROM orchestration_v2_legacy_imports WHERE transcript_imported_at IS NULL`;
            assert.equal(shells[0]?.count, pending);
          }),
        },
      ]);
      yield* importer.importPendingTranscripts;
      assert.equal(yield* importer.pendingThreadCount, 0);
      const failures = yield* sql`SELECT thread_id FROM orchestration_v2_legacy_imports
        WHERE transcript_imported_at IS NULL OR last_error IS NOT NULL`;
      assert.lengthOf(failures, 0);
      const before = yield* sql`SELECT COUNT(*) AS count FROM orchestration_events`;
      assert.equal((yield* importer.reconcileShells).importedThreadCount, 0);
      yield* runForkV1Backfills();
      assert.equal((yield* importer.importPendingTranscripts).importedMessageCount, 0);
      assert.deepEqual(yield* sql`SELECT COUNT(*) AS count FROM orchestration_events`, before);
      assert.deepEqual(yield* runMigrations(), []);
      assert.deepEqual(
        yield* sql`SELECT migration_id, name FROM effect_sql_migrations WHERE migration_id = 63`,
        [{ migration_id: 63, name: "DropUnusedV1Projections" }],
      );
    }).pipe(Effect.provide(forkV1SnapshotLayer(snapshotPath)));
    assert.deepEqual(retainedSnapshot(snapshotPath), before63);
    assert.deepEqual(messagesAndLinks(), sourceMessagesAndLinks);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("drops unused V1 projection tables on already-migrated databases", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* runMigrations({ toMigrationInclusive: 62 });
    yield* sql`INSERT INTO effect_sql_migrations (migration_id, name) VALUES (63, 'DropUnusedV1Projections')`;
    yield* runMigrations();
    // Simulate a pre-drop Chromeria database where migration 63 was a no-op.
    yield* dropUnusedV1Projections;
    const rows = yield* sql<{ readonly name: string }>`
      SELECT name FROM sqlite_master WHERE type = 'table'
    `;
    const tables = new Set(rows.map((row) => row.name));
    for (const dropped of UNUSED_V1_PROJECTION_TABLES) {
      assert.isFalse(tables.has(dropped), dropped);
    }
    assert.isTrue(tables.has("orchestration_command_receipts"));
    assert.isTrue(tables.has("projection_threads"));
    assert.isTrue(tables.has("projection_thread_messages"));
    // Second call is an idempotent no-op.
    yield* dropUnusedV1Projections;
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);
