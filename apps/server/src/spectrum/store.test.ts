import { assert, it } from "@effect/vitest";
import { CommandId, MessageId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { APPEND, makeState } from "./testFixtures.ts";
import { NOW } from "./testFixtures.ts";
import {
  applySpectrumMutation,
  ensureSpectrumSchema,
  insertSpectrum,
  readSpectrum,
  SpectrumMutationRejected,
  SpectrumStoreError,
} from "./store.ts";

const database = Layer.fresh(SqlitePersistence.layerMemory);
const prepared = Effect.gen(function* () {
  yield* ensureSpectrumSchema;
  yield* insertSpectrum(makeState({ outbox: [APPEND] }));
});
const read = Effect.gen(function* () {
  return Option.getOrThrow(yield* readSpectrum(APPEND.threadId));
});

it.effect("retains the exact narrowed report and human abandonment after outbox consumption", () =>
  Effect.gen(function* () {
    yield* ensureSpectrumSchema;
    const state = makeState();
    const report = {
      type: "message.dispatch" as const,
      commandId: CommandId.make("report:attempt:1"),
      threadId: state.callerThreadId,
      messageId: MessageId.make("report:message:1"),
      createdBy: "system" as const,
      creationSource: "server" as const,
      text: "Immutable report\n🟦",
      attachments: [],
      dispatchMode: { type: "queue_after_active" as const },
    };
    yield* insertSpectrum({ ...state, outbox: [report], report });
    const stored = yield* read;
    const next = {
      ...stored,
      revision: 1,
      outbox: [],
      reportAbandonment: {
        commandId: report.commandId,
        person: "alice",
        abandonedAt: NOW,
      },
    };
    yield* applySpectrumMutation({ expectedRevision: 0, expectedGeneration: 0, state: next });
    assert.deepStrictEqual(yield* read, next);
  }).pipe(Effect.provide(database)),
);

it.effect(
  "refuses duplicate participant threads before persisting colliding barrier identities",
  () =>
    Effect.gen(function* () {
      yield* ensureSpectrumSchema;
      const state = makeState();
      const duplicate = {
        ...state,
        participants: [state.participants[0]!, state.participants[0]!],
      };
      const result = yield* insertSpectrum(duplicate).pipe(Effect.result);
      assert.isTrue(result._tag === "Failure");
      assert.isTrue(Option.isNone(yield* readSpectrum(state.threadId)));
      yield* insertSpectrum(state);
      assert.deepStrictEqual(Option.getOrThrow(yield* readSpectrum(state.threadId)), state);
    }).pipe(Effect.provide(database)),
);

it.effect("recovers exact persisted inbox, outbox and request identities", () =>
  Effect.gen(function* () {
    yield* ensureSpectrumSchema;
    const state = makeState({
      inbox: [MessageId.make("user-input")],
      outbox: [APPEND],
      schedulerRunId: "scheduler-original-run",
    });
    yield* insertSpectrum(state);
    yield* ensureSpectrumSchema;
    assert.deepStrictEqual(Option.getOrThrow(yield* readSpectrum(state.threadId)), state);
  }).pipe(Effect.provide(database)),
);

it.effect("atomically advances a revision and refuses a stale outbox replay", () =>
  Effect.gen(function* () {
    yield* prepared;
    const old = yield* read;
    const mutation = {
      expectedRevision: 0,
      expectedGeneration: 0,
      state: { ...old, revision: 1, outbox: [] },
    };
    yield* applySpectrumMutation(mutation);
    assert.deepStrictEqual(yield* read, mutation.state);
    const failure = yield* applySpectrumMutation(mutation).pipe(Effect.flip);
    assert.instanceOf(failure, SpectrumMutationRejected);
    if (failure._tag === "SpectrumMutationRejected") assert.strictEqual(failure.kind, "stale");
    assert.deepStrictEqual(yield* read, mutation.state);
  }).pipe(Effect.provide(database)),
);

it.effect("rolls back mutations and inbox/outbox consumption when a later operation fails", () =>
  Effect.gen(function* () {
    yield* prepared;
    const sql = yield* SqlClient.SqlClient;
    const old = yield* read;
    const failure = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* applySpectrumMutation({
            expectedRevision: 0,
            expectedGeneration: 0,
            state: { ...old, revision: 1, transcript: [APPEND.messageId], outbox: [] },
          });
          return yield* Effect.fail("event-write-failed");
        }),
      )
      .pipe(Effect.flip);
    assert.strictEqual(failure, "event-write-failed");
    assert.deepStrictEqual(yield* read, old);
  }).pipe(Effect.provide(database)),
);

it.effect("migrates a version 1 row once by dropping its event cursor", () =>
  Effect.gen(function* () {
    yield* ensureSpectrumSchema;
    const state = makeState({ outbox: [APPEND] });
    yield* insertSpectrum(state);
    const sql = yield* SqlClient.SqlClient;
    yield* sql`UPDATE fork_spectra
      SET payload_json = json_set(payload_json, '$.version', 1, '$.cursor', 193)`;
    assert.instanceOf(yield* readSpectrum(state.threadId).pipe(Effect.flip), SpectrumStoreError);
    yield* ensureSpectrumSchema;
    yield* ensureSpectrumSchema;
    assert.deepStrictEqual(yield* read, state);
    const [row] = yield* sql<{
      readonly payload_json: string;
    }>`SELECT payload_json FROM fork_spectra`;
    assert.notInclude(row!.payload_json, "cursor");
  }).pipe(Effect.provide(database)),
);

it.effect("refuses modification of original report ownership", () =>
  Effect.gen(function* () {
    yield* ensureSpectrumSchema;
    const old = makeState({ schedulerRunId: "run-one" });
    yield* insertSpectrum(old);
    for (const next of [
      { ...old, revision: 1, schedulerRunId: "run-two" },
      { ...old, revision: 3 },
    ]) {
      const failure = yield* applySpectrumMutation({
        expectedRevision: 0,
        expectedGeneration: 0,
        state: next,
      }).pipe(Effect.flip);
      assert.instanceOf(failure, SpectrumMutationRejected);
      if (failure._tag === "SpectrumMutationRejected")
        assert.strictEqual(failure.kind, "invalid-transition");
    }
    assert.deepStrictEqual(yield* read, old);
  }).pipe(Effect.provide(database)),
);

it.effect("rejects corrupt persisted state rather than silently starting a fresh controller", () =>
  Effect.gen(function* () {
    yield* prepared;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`UPDATE fork_spectra SET payload_json = '{"version":99}' WHERE thread_id = ${APPEND.threadId}`;
    const failure = yield* readSpectrum(APPEND.threadId).pipe(Effect.flip);
    assert.instanceOf(failure, SpectrumStoreError);
  }).pipe(Effect.provide(database)),
);

it.effect(
  "drains retired outbox effects without allowing recovery to reopen a stopped generation",
  () =>
    Effect.gen(function* () {
      yield* ensureSpectrumSchema;
      const stopped = makeState({ status: "retired", outbox: [APPEND] });
      yield* insertSpectrum(stopped);
      const failure = yield* applySpectrumMutation({
        expectedRevision: 0,
        expectedGeneration: 0,
        state: { ...stopped, revision: 1, status: "active" },
      }).pipe(Effect.flip);
      assert.instanceOf(failure, SpectrumMutationRejected);
      const drained = { ...stopped, revision: 1, outbox: [] };
      yield* applySpectrumMutation({ expectedRevision: 0, expectedGeneration: 0, state: drained });
      assert.deepStrictEqual(yield* read, drained);
    }).pipe(Effect.provide(database)),
);
