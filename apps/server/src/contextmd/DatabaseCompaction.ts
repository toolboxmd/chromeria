import { DATABASE_COMPACTION_RECOMMENDED_BYTES } from "@t3tools/contracts/settings";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeURL from "node:url";

import * as DatabaseMaintenance from "../persistence/DatabaseMaintenance.ts";

// ContextMD serving keeps its own database beside the main one, so the main repair never reaches it.
const locate = Effect.fn("contextmd.DatabaseCompaction.locate")(function* (databasePath: string) {
  const path = yield* Path.Path;
  return path.join(path.dirname(databasePath), "contextmd.sqlite");
});

/** Storage of the serving database when only a rewrite gives its space back, or null. */
export const inspectServingDatabase = Effect.fn("contextmd.DatabaseCompaction.inspect")(function* (
  databasePath: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const filename = yield* locate(databasePath);
  if (!(yield* fs.exists(filename))) return null;
  const storage = yield* DatabaseMaintenance.readStorage.pipe(
    Effect.provide(NodeSqliteClient.layer({ filename, readonly: true })),
  );
  return storage.autoVacuum === 2 &&
    storage.reclaimableBytes < DATABASE_COMPACTION_RECOMMENDED_BYTES
    ? null
    : storage;
});

/** Rewrites the serving database with incremental auto_vacuum on. The server must be stopped. */
export const compactServingDatabase = Effect.fn("contextmd.DatabaseCompaction.compact")(function* (
  databasePath: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const filename = yield* locate(databasePath);
  return yield* Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const before = yield* DatabaseMaintenance.readStorage;
    yield* DatabaseMaintenance.checkReclaimSpace(
      filename,
      before.databaseBytes - before.reclaimableBytes,
    );
    // Only a VACUUM can turn incremental auto_vacuum on for an existing database.
    yield* sql`PRAGMA auto_vacuum = INCREMENTAL`;
    yield* sql`VACUUM`;
    yield* sql`PRAGMA wal_checkpoint(TRUNCATE)`;
    return {
      beforeBytes: before.databaseBytes,
      afterBytes: Number((yield* fs.stat(filename)).size),
    };
  }).pipe(
    // Never create an empty database if the file disappears before open.
    Effect.provide(
      NodeSqliteClient.layer({ filename: `${NodeURL.pathToFileURL(filename).href}?mode=rw` }),
    ),
    Effect.catchTags({
      SqlError: (cause) => new DatabaseMaintenance.DatabaseCompactError({ path: filename, cause }),
    }),
  );
});
