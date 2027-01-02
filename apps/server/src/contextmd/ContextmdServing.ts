import { isKeepWarmPingMessage } from "@t3tools/contracts/threadIdleMode";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Random from "effect/Random";
import * as Exit from "effect/Exit";
import { callOwner, checkReads, readOwner, type HookSnapshot } from "./HookCapture.ts";
import { toolId, tools } from "./KnowledgeQuery.ts";

import { resolvePolicy } from "./Policy.ts";
import { Stage1 } from "./Stage1.ts";
import * as Digest from "effect/crypto/Digest";
/**
 * ContextMD serving state: a hook posts each moment here; the service matches entries, joins the
 * running Chromeria run, decides what to serve or deny, and reserves it until the hook settles. State
 * and the serving log live in `<stateDir>/contextmd.sqlite`; see `ContextmdRoute` and `Cue.ts`.
 */
import * as NodeSqlite from "node:sqlite";

import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as ServerActivation from "../serverActivation.ts";
import {
  COLLECT_MS,
  scoreEntry,
  CueClient,
  PROBE_SECONDS,
  httpTransport,
  transcriptItems,
  type AfterReply,
  type CancelReason,
  type CueReply,
  type TranscriptRow,
} from "./Cue.ts";
import * as Select from "./Select.ts";
import { HARNESSES } from "./Harnesses.ts";
import * as Shown from "./Shown.ts";
import { tooLateAfterAction, type Selection } from "./Selection.ts";
import * as Store from "./Store.ts";
import type { ParseCache } from "./Store.ts";
import {
  type CueMoment,
  ServingState,
  isHoldout,
  type ReadCheck,
  type Reply,
  type RunJoin,
  type Unserved,
  type ShownCheck,
  type SessionInstructions,
} from "./ServingState.ts";

export const MAX_BODY_BYTES = 1_048_576;
/**
 * Every moment replies within this many milliseconds of its arrival, whatever its steps cost; only a
 * user message that asks Cue gets `USER_MESSAGE_EXTRA_MS` more. It fits a 2 s hook cut-off: the hook's
 * spawn, connect, queueing and transfer took up to 600 ms at p99 (Grok, rocky, 2026-10-13), and 200 ms
 * stay spare.
 */
export const MOMENT_BUDGET_MS = 1200;
/**
 * Kept back from the budget for the reply after the moment's work: the decision itself, and a timer
 * firing late while the event loop is busy (up to 236 ms seen on rocky's Cue collects).
 */
const REPLY_RESERVE_MS = 250;
/** A Cue wait ends this long before the moment's work is cut, so a late score still leaves it served. */
const CUE_MARGIN_MS = 50;
/**
 * TEMPORARY (toolboxmd/chromeria#248): added to a user message's budget once it asks Cue, so it waits
 * until 1.6 s. Remove when Cue answers at least 98% of user messages within the old limit (about
 * 0.9 s) over one day on bestia and rocky. ContextMD's hook cut-off (2.7 s) must outlast it.
 */
const USER_MESSAGE_EXTRA_MS = 700;
/** Bound authenticated startup payloads that outlive their hook, including outside sessions. */
const STARTUP_TTL_SECONDS = 10;
const STARTUP_LIMIT = 32;
const STARTUP_BYTES = 4 * MAX_BODY_BYTES;
/**
 * agy projects a command's exit code just after its PostToolUse. A result whose output lost its
 * status line waits this long for it, bounded like retained startups.
 */
const LATE_EXIT_SECONDS = 60;
const LATE_LIMIT = 32;
const LATE_BYTES = 4 * MAX_BODY_BYTES;
/** Cue's window reads the last user messages, the replies between them and the work since the last one. */
const TRANSCRIPT_USERS = 6;
const TRANSCRIPT_REPLIES = 100;
const TRANSCRIPT_SINCE = 100;
const STORE_CACHE_TTL_MS = 3_000;
const DIR_CACHE_TTL_MS = 5_000;
const BEFORE_DONE_GRACE_MS = 15_000;
const PRUNE_INTERVAL_SECONDS = 3_600;
/** TTL for cached ContextMD store loads; tests may override to 0 or advance TestClock. */
export const StoreCacheTtlMs = Context.Reference<number>(
  "t3/contextmd/ContextmdServing/StoreCacheTtlMs",
  { defaultValue: () => STORE_CACHE_TTL_MS },
);
const EMPTY_LIBRARY: Store.Library = {
  entries: [],
  cue: [],
  owners: {},
  errors: [],
  legacy: [],
};
const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

type MomentPhase =
  | "authorization"
  | "off_flag"
  | "request"
  | "body"
  | "identity"
  | "config"
  | "run_join"
  | "project_directory"
  | "satrapy_discovery"
  | "library_load"
  | "selection"
  | "late_results"
  | "pointer_configured"
  | "pointer_prepare"
  | "deny_checks"
  | "read_checks"
  | "cue_window"
  | "cue_wait";

export interface MomentRequest {
  /** Whether the hook's credential may read; checked inside the moment's budget. */
  readonly authorized: Effect.Effect<boolean>;
  readonly harness: string | undefined;
  readonly delivery: string | undefined;
  readonly pointerDelivery?: string | undefined;
  readonly contentLength: number | undefined;
  /** The request body, or null when it exceeds `MAX_BODY_BYTES` or cannot be read. */
  readonly body: Effect.Effect<string | null>;
}

export class StateOpenError extends Schema.TaggedError<StateOpenError>()(
  "ContextmdStateOpenError",
  {
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Failed to open the ContextMD serving state file.";
  }
}

export type MomentResponse = (Reply | { readonly status: 400 } | { readonly status: 401 }) & {
  readonly afterReply?: AfterReply;
};
interface Handoff {
  cont?: AfterReply;
  attach?: (id: number) => void;
  timedOut?: boolean;
  captureMs?: number;
  pins?: ReturnType<Stage1["procedures"]>;
}

export class SessionInstructionsError extends Schema.TaggedError<SessionInstructionsError>()(
  "ContextmdSessionInstructionsError",
  {
    operation: Schema.Literals(["stage", "record", "attach"]),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Failed to account for native session instructions.";
  }
}

export class PointerDeliveryError extends Schema.TaggedError<PointerDeliveryError>()(
  "ContextmdPointerDeliveryError",
  {
    delivery: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Failed to move the ContextMD pointer delivery.";
  }
}

interface InstructionsStage {
  readonly reservation: string | null;
  readonly text: string | undefined;
}

interface InstallationReceipt {
  readonly nativeSessionId: string;
  readonly text: string;
  readonly site: "open" | "fallback" | "rollback";
}

interface NativeForkRequest {
  readonly driver: string;
  readonly threadId: string;
  readonly runId: string;
  readonly sourceThreadId: string;
  readonly source: OrchestrationV2ProviderThread;
  readonly target: OrchestrationV2ProviderThread;
  readonly boundaryAt: DateTime.Utc;
}

/** An agy shell result held until its exit code is projected, then served as any other moment. */
interface LateResult {
  readonly session: string;
  readonly join: Extract<RunJoin, { type: "run" }>;
  readonly turn: string | null;
  readonly call: string;
  readonly request: MomentRequest;
  readonly bytes: number;
  readonly receivedAt: number;
  replay?: Fiber.Fiber<MomentResponse>;
}

interface PendingStartup {
  readonly session: string;
  readonly request: MomentRequest;
  readonly bytes: number;
  readonly receivedAt: number;
  readonly finished: Deferred.Deferred<void>;
  readonly write: PromiseWithResolvers<CancelReason | null>;
  registeredRunId: string | null;
  phase: "waiting" | "recovering";
}

export class ContextmdServing extends Context.Service<
  ContextmdServing,
  {
    readonly stage1?: Stage1 | null;
    readonly moment: (request: MomentRequest) => Effect.Effect<MomentResponse>;
    /** Called only after the running attempt's native identity has committed. */
    readonly nativeSessionRegistered: (input: {
      readonly nativeSessionId: string;
      readonly runId: string;
    }) => Effect.Effect<void>;
    readonly settle: (delivery: string) => Effect.Effect<{ readonly status: 204 | 404 }>;
    /** The hook dropped a reserved reply before the model saw it. */
    readonly release: (delivery: string) => Effect.Effect<{ readonly status: 204 | 404 }>;
    readonly checkShown: Effect.Effect<void>;
    readonly pointerApplying: (
      delivery: string,
    ) => Effect.Effect<{ readonly status: 204 | 409 }, PointerDeliveryError>;
    readonly pointerSettle: (
      delivery: string,
    ) => Effect.Effect<{ readonly status: 204 | 409 }, PointerDeliveryError>;
    readonly pointerRelease: (
      delivery: string,
      reason: string,
    ) => Effect.Effect<{ readonly status: 204 | 409 }, PointerDeliveryError>;
    readonly currentInstructions: (
      driver: string,
    ) => Effect.Effect<string | undefined, SessionInstructionsError>;
    readonly stageSessionInstructions: (input: {
      readonly driver: string;
      readonly threadId: string;
      readonly runId: string;
    }) => Effect.Effect<InstructionsStage, SessionInstructionsError>;
    readonly recordInstallations: (
      receipts: ReadonlyArray<InstallationReceipt>,
      input: { readonly threadId: string },
    ) => Effect.Effect<void, SessionInstructionsError>;
    readonly attachSessionInstructions: (input: {
      readonly driver: string;
      readonly threadId: string;
      readonly runId: string;
      readonly nativeSessionId: string;
      readonly reservation: string | null;
    }) => Effect.Effect<void, SessionInstructionsError>;
    readonly releaseSessionInstructions: (reservation: string | null) => Effect.Effect<void>;
    readonly recordNativeFork: (fork: NativeForkRequest) => Effect.Effect<void>;
    /** Log a hook call the transport refused for its credential. */
    readonly rejected: (request: {
      readonly harness: string | undefined;
      readonly delivery: string | undefined;
    }) => Effect.Effect<void>;
  }
>()("t3/contextmd/ContextmdServing") {}

/** The self-check: the run-attempt contract this module reads must be present. */
const checkContract = Effect.fn("ContextmdServing.checkContract")(
  function* (sql: SqlClient.SqlClient) {
    const columns = yield* sql<{ readonly name: string }>`
      SELECT name FROM pragma_table_info('orchestration_v2_projection_run_attempts')`;
    const names = new Set(columns.map((c) => c.name));
    if (!["run_id", "thread_id", "status", "payload_json"].every((c) => names.has(c))) return false;
    const [counts] = yield* sql<{ readonly total: number; readonly native: number }>`
      SELECT count(*) AS total,
        count(json_extract(payload_json, '$.nativeThreadId')) AS native
      FROM (SELECT payload_json FROM orchestration_v2_projection_run_attempts ORDER BY rowid DESC LIMIT 50)`;
    return counts === undefined || counts.total === 0 || counts.native > 0;
  },
  Effect.orElseSucceed(() => false),
);

/** The field of each projected item type that holds what the model was shown for the call. */
const RESULT_FIELD: Readonly<Record<string, string>> = {
  command_execution: "output",
  dynamic_tool: "output",
  file_change: "diffStr",
};
/** Item statuses after which the projected result no longer changes. */
const TERMINAL = new Set(["completed", "failed", "cancelled", "interrupted"]);

/**
 * Every string in a finished projected turn item's result field: the text the model was
 * shown for the call, never its input. Null while the item is unfinished or has no result
 * field the module knows, so the deny stays pending.
 */
const shownOutput = (row: {
  readonly type: string;
  readonly status: string;
  readonly payload_json: string;
}) => {
  const field = RESULT_FIELD[row.type];
  if (field === undefined || !TERMINAL.has(row.status)) return null;
  const item = decodeJson(row.payload_json);
  const output =
    Option.isSome(item) && typeof item.value === "object" && item.value !== null
      ? (item.value as Record<string, unknown>)[field]
      : undefined;
  const strings = (value: unknown): string[] =>
    typeof value === "string"
      ? [value]
      : Array.isArray(value)
        ? value.flatMap(strings)
        : typeof value === "object" && value !== null
          ? Object.values(value).flatMap(strings)
          : [];
  return strings(output);
};

const make = Effect.gen(function* () {
  const serviceScope = yield* Effect.scope;
  const config = yield* ServerConfig.ServerConfig;
  const sql = yield* SqlClient.SqlClient;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const dir = path.join(config.stateDir, "contextmd");
  // Serving must never stop Chromeria from starting: a state file that cannot be opened
  // (unwritable, corrupt, from an incompatible build) disables serving instead.
  const opened = yield* fileSystem.makeDirectory(dir, { recursive: true }).pipe(
    Effect.andThen(
      Effect.try({
        try: () => {
          const db = new NodeSqlite.DatabaseSync(path.join(config.stateDir, "contextmd.sqlite"));
          try {
            return { db, state: new ServingState(db) };
          } catch (cause) {
            db.close();
            throw cause;
          }
        },
        catch: (cause) => new StateOpenError({ cause }),
      }),
    ),
    Effect.asSome,
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD serving is disabled: its state file could not be opened", {
        cause,
      }).pipe(Effect.as(Option.none<{ db: NodeSqlite.DatabaseSync; state: ServingState }>())),
    ),
  );
  if (Option.isNone(opened)) {
    return ContextmdServing.of({
      moment: Effect.fn("ContextmdServing.moment")(() => Effect.succeed({ status: 204 } as const)),
      nativeSessionRegistered: Effect.fn("ContextmdServing.nativeSessionRegistered")(
        () => Effect.void,
      ),
      settle: Effect.fn("ContextmdServing.settle")(() => Effect.succeed({ status: 404 } as const)),
      release: Effect.fn("ContextmdServing.release")(() =>
        Effect.succeed({ status: 404 } as const),
      ),
      pointerApplying: Effect.fn("ContextmdServing.pointerApplying")(() =>
        Effect.succeed({ status: 409 } as const),
      ),
      pointerSettle: Effect.fn("ContextmdServing.pointerSettle")(() =>
        Effect.succeed({ status: 409 } as const),
      ),
      pointerRelease: Effect.fn("ContextmdServing.pointerRelease")(() =>
        Effect.succeed({ status: 409 } as const),
      ),
      currentInstructions: Effect.fn("ContextmdServing.currentInstructions")(
        () => Effect.undefined,
      ),
      stageSessionInstructions: Effect.fn("ContextmdServing.stageSessionInstructions")(() =>
        Effect.succeed({ reservation: null, text: undefined }),
      ),
      recordInstallations: Effect.fn("ContextmdServing.recordInstallations")(function* (receipts) {
        if (receipts.length > 0)
          return yield* new SessionInstructionsError({
            operation: "record",
            cause: new Error("Serving state unavailable"),
          });
      }),
      attachSessionInstructions: Effect.fn("ContextmdServing.attachSessionInstructions")(
        function* (input) {
          if (input.driver === "grok")
            return yield* new SessionInstructionsError({
              operation: "attach",
              cause: new Error("Serving state unavailable"),
            });
        },
      ),
      releaseSessionInstructions: Effect.fn("ContextmdServing.releaseSessionInstructions")(
        () => Effect.void,
      ),
      recordNativeFork: Effect.fn("ContextmdServing.recordNativeFork")(() => Effect.void),
      rejected: Effect.fn("ContextmdServing.rejected")(() => Effect.void),
      checkShown: Effect.void,
    });
  }
  const { db, state } = opened.value;
  const clock = yield* Clock.Clock;
  const storeCacheTtlMs = yield* StoreCacheTtlMs;
  const parsed: ParseCache = new Map();
  const configCache: Select.ConfigCache = new Map();
  const libraryDirCache = new Map<
    string,
    {
      readonly value: Effect.Success<ReturnType<typeof Store.projectLibrary>>;
      readonly expiresAtMs: number;
    }
  >();
  const headCommitCache = new Map<
    string,
    { readonly value: string | null; readonly expiresAtMs: number }
  >();
  const storeCache = new Map<
    string,
    {
      readonly library: Store.Library;
      readonly expiresAtMs: number;
      readonly targetsAtMs: number;
      readonly dirty: Map<string, FileSystem.WatchEvent>;
    }
  >();
  const watchers = yield* FiberMap.make<string>();
  const recentJoinedRuns = new Map<
    string,
    { readonly runId: string; readonly threadId: string; readonly seenAtMs: number }
  >();
  const pruneStore = Effect.fnUntraced(function* () {
    const now = clock.currentTimeMillisUnsafe();
    const retained = new Set<string>();
    for (const [key, { library, expiresAtMs }] of storeCache) {
      if (expiresAtMs <= now) {
        storeCache.delete(key);
      } else {
        for (const root of Object.keys(library.owners)) retained.add(root);
      }
    }
    for (const file of parsed.keys()) {
      if (!retained.has(path.dirname(file))) parsed.delete(file);
    }
    const obsolete = [...watchers].flatMap(([root, fiber]) => (retained.has(root) ? [] : [fiber]));
    yield* Fiber.interruptAll(obsolete);
  });
  const watchStoreDir = (root: string) =>
    fileSystem.watch(root).pipe(
      Stream.runForEach((event) =>
        Effect.sync(() => {
          headCommitCache.delete(root);
          const file = path.resolve(root, event.path);
          parsed.delete(file);
          for (const hit of storeCache.values()) {
            if (Object.hasOwn(hit.library.owners, root)) hit.dirty.set(file, event);
          }
        }),
      ),
      Effect.ignore,
      FiberMap.run(watchers, root, { onlyIfMissing: true }),
    );
  const cachedLibraryDir = Effect.fnUntraced(function* (directory: string) {
    const nowMs = clock.currentTimeMillisUnsafe();
    const hit = libraryDirCache.get(directory);
    if (hit !== undefined && nowMs < hit.expiresAtMs) return hit.value;
    const value = yield* Store.projectLibrary(directory);
    if (libraryDirCache.size >= 512) {
      const oldest = libraryDirCache.keys().next().value;
      if (oldest !== undefined) libraryDirCache.delete(oldest);
    }
    libraryDirCache.set(directory, { value, expiresAtMs: nowMs + DIR_CACHE_TTL_MS });
    return value;
  });
  const cachedHeadCommit = Effect.fnUntraced(function* (directory: string) {
    const nowMs = clock.currentTimeMillisUnsafe();
    const hit = headCommitCache.get(directory);
    if (hit !== undefined && nowMs < hit.expiresAtMs) return hit.value;
    const value = yield* Store.headCommit(directory);
    if (headCommitCache.size >= 512) {
      const oldest = headCommitCache.keys().next().value;
      if (oldest !== undefined) headCommitCache.delete(oldest);
    }
    headCommitCache.set(directory, { value, expiresAtMs: nowMs + DIR_CACHE_TTL_MS });
    return value;
  });
  const cachedLoadStore = Effect.fnUntraced(function* (sources: ReadonlyArray<Store.Source>) {
    if (storeCacheTtlMs <= 0) return yield* Store.load(sources, new Map());
    const nowMs = clock.currentTimeMillisUnsafe();
    const key = sources
      .map(
        (s) =>
          `${s.exactOnly ? "2" : s.registered ? "1" : "0"}:${s.directory}\u0001${s.root ?? ""}`,
      )
      .join("\0");
    const hit = storeCache.get(key);
    const fresh = hit && nowMs < hit.expiresAtMs;
    if (fresh && !hit.dirty.size && nowMs < hit.targetsAtMs) return hit.library;
    const changes = new Map(hit?.dirty);
    const library = yield* Store.load(
      sources,
      parsed,
      fresh && hit.library.names ? { names: hit.library.names, dirty: changes } : undefined,
    );
    // An interrupted refresh must leave its edits dirty. Do not lose a newer
    // notification for the same path or overwrite a concurrent refresh.
    if (storeCache.get(key) !== hit) return library;
    if (hit)
      for (const [file, event] of changes)
        if (hit.dirty.get(file) === event) hit.dirty.delete(file);
    storeCache.delete(key);
    if (storeCache.size >= 64) {
      const oldest = storeCache.keys().next().value;
      if (oldest !== undefined) storeCache.delete(oldest);
    }
    storeCache.set(key, {
      library,
      expiresAtMs: fresh ? hit.expiresAtMs : clock.currentTimeMillisUnsafe() + 60_000,
      targetsAtMs: clock.currentTimeMillisUnsafe() + storeCacheTtlMs,
      dirty: hit?.dirty ?? new Map(),
    });
    yield* pruneStore();
    for (const root of Object.keys(library.owners)) {
      if (!FiberMap.hasUnsafe(watchers, root)) yield* watchStoreDir(root);
    }
    return library;
  });
  const startups = new Map<string, PendingStartup>();
  const lateResults = new Map<string, LateResult>();
  const recovering = new Map<
    string,
    { readonly runId: string; readonly ready: Deferred.Deferred<void> }
  >();
  let activeCue: { url: string; client: CueClient } | undefined;
  const cueClient = (url: string) => {
    if (activeCue?.url === url) return activeCue.client;
    const nowMs = () => clock.currentTimeMillisUnsafe();
    const client = new CueClient(httpTransport(url), nowMs, !state.cueDown(url), (available) => {
      if (available) state.clearCueDown(url);
      else state.markCueDown(url, nowMs() / 1000);
    });
    activeCue = { url, client };
    return client;
  };
  const servingConfig = yield* Select.configFile;
  const home = yield* HostProcess.HomeDirectory;
  const stage1 = yield* Effect.sync(() =>
    Stage1.open(path.join(path.dirname(servingConfig), "knowledge.json"), home, config.dbPath, db),
  ).pipe(
    Effect.catchCause(() =>
      Effect.logWarning("ContextMD knowledge disabled: startup failed").pipe(Effect.as(null)),
    ),
  );
  if (stage1) {
    state.setObserver(stage1.obs);
    yield* Effect.addFinalizer(() => Effect.sync(() => stage1.close()));
    yield* ServerActivation.forkParked(
      Effect.promise(() => stage1.index.start()).pipe(
        Effect.catchCause(() => Effect.logWarning("ContextMD index unavailable")),
      ),
    );
  }
  let shadow: { url: string; client: CueClient } | undefined;
  const shadowClient = (url: string) => {
    if (shadow?.url !== url)
      shadow = {
        url,
        client: new CueClient(httpTransport(url), () => clock.currentTimeMillisUnsafe()),
      };
    return shadow.client;
  };
  const mapped = yield* checkContract(sql);
  if (!mapped) {
    yield* Effect.logWarning("ContextMD serving is disabled: the run-attempt contract changed");
  }
  yield* Effect.addFinalizer(() => Effect.sync(() => db.close()));

  const nowSeconds = Clock.currentTimeMillis.pipe(Effect.map((ms) => ms / 1000));
  const canServe = () =>
    fileSystem.exists(path.join(dir, "off")).pipe(Effect.map((off) => mapped && !off));
  const withFiles = <A, E>(
    work: Effect.Effect<
      A,
      E,
      FileSystem.FileSystem | Path.Path | SecureRandom.SecureRandom | Digest.Digest
    >,
  ) =>
    work.pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
      Effect.provideService(SecureRandom.SecureRandom, crypto),
      Effect.provideService(Digest.Digest, digest),
    );
  const instructions = Effect.fn("ContextmdServing.instructions")(function* (
    candidate: NonNullable<Selection["greatLibrary"]>,
  ) {
    const text = Select.greatLibraryText(candidate.text);
    return {
      entry: candidate.entry,
      version: candidate.version,
      text,
      bytes: Buffer.byteLength(text, "utf8"),
      owners: {
        [path.dirname(candidate.entry)]: yield* cachedHeadCommit(path.dirname(candidate.entry)),
      },
    } satisfies SessionInstructions;
  });
  const currentConfigured = Effect.fn("ContextmdServing.currentConfigured")(function* () {
    if (!(yield* canServe())) return null;
    return yield* Select.loadConfig(servingConfig).pipe(
      Effect.flatMap(Select.configuredGreatLibrary),
    );
  }, withFiles);
  const instructionsError =
    (operation: SessionInstructionsError["operation"]) => (cause: unknown) =>
      new SessionInstructionsError({ operation, cause });

  const currentInstructions: ContextmdServing["Service"]["currentInstructions"] = Effect.fn(
    "ContextmdServing.currentInstructions",
  )(
    function* (driver) {
      if (driver !== "grok" || !(yield* canServe())) return undefined;
      const candidate = yield* Select.loadConfig(servingConfig).pipe(
        Effect.flatMap(Select.prepareGreatLibrary),
      );
      return candidate === null ? undefined : Select.greatLibraryText(candidate.text);
    },
    withFiles,
    Effect.catchCause((cause) => Effect.fail(instructionsError("stage")(cause))),
  );

  const stageSessionInstructions: ContextmdServing["Service"]["stageSessionInstructions"] =
    Effect.fn("ContextmdServing.stageSessionInstructions")(
      function* (input) {
        if (input.driver !== "grok" || !(yield* canServe()))
          return { reservation: null, text: undefined };
        const config = yield* Select.loadConfig(servingConfig);
        const candidate = yield* Select.prepareGreatLibrary(config);
        const current = candidate === null ? null : yield* instructions(candidate);
        const now = yield* nowSeconds;
        state.releaseStale(now);
        const delivery = yield* crypto.uuidV4().pipe(Effect.orDie);
        const reservation = state.stageSessionInstructions({
          ...input,
          delivery,
          current,
          now,
          ...(candidate === null && config.greatLibrary !== undefined
            ? { missing: config.greatLibrary }
            : {}),
        });
        return { reservation, text: reservation === null ? undefined : current?.text };
      },
      withFiles,
      Effect.catchCause((cause) => Effect.fail(instructionsError("stage")(cause))),
    );

  const recordInstallations: ContextmdServing["Service"]["recordInstallations"] = Effect.fn(
    "ContextmdServing.recordInstallations",
  )(
    function* (receipts, input) {
      for (const receipt of receipts) {
        const entry = Select.greatLibraryEntry(receipt.text);
        if (
          entry === null ||
          receipt.text !== Select.greatLibraryText(Select.greatLibraryLine(entry))
        ) {
          return yield* new SessionInstructionsError({
            operation: "record",
            cause: new Error("Invalid native instructions receipt"),
          });
        }
        const candidate = yield* Select.configuredGreatLibrary({
          exactKeys: [],
          cue: [],
          sessionStart: [],
          cueUrl: null,
          greatLibrary: entry,
        });
        const installed = yield* instructions(candidate!);
        state.recordInstallation({
          ...installed,
          session: receipt.nativeSessionId,
          threadId: input.threadId,
          site: receipt.site,
          now: yield* nowSeconds,
        });
      }
    },
    withFiles,
    Effect.catchCause((cause) => Effect.fail(instructionsError("record")(cause))),
  );

  const attachSessionInstructions: ContextmdServing["Service"]["attachSessionInstructions"] =
    Effect.fn("ContextmdServing.attachSessionInstructions")(
      function* (input) {
        if (input.driver !== "grok") return;
        const candidate = yield* currentConfigured();
        const current = candidate === null ? null : yield* instructions(candidate);
        state.attachSessionInstructions({
          ...input,
          session: input.nativeSessionId,
          current,
          delivery: yield* crypto.uuidV4().pipe(Effect.orDie),
          now: yield* nowSeconds,
        });
      },
      withFiles,
      Effect.catchCause((cause) => Effect.fail(instructionsError("attach")(cause))),
    );

  const releaseSessionInstructions: ContextmdServing["Service"]["releaseSessionInstructions"] = (
    reservation,
  ) =>
    Effect.sync(() => {
      if (reservation !== null) state.releaseReservation(reservation);
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("ContextMD session stage release failed", { cause }),
      ),
    );

  const recordNativeFork: ContextmdServing["Service"]["recordNativeFork"] = Effect.fn(
    "ContextmdServing.recordNativeFork",
  )(
    function* (fork) {
      if (
        (fork.driver !== "codex" && fork.driver !== "claudeAgent" && fork.driver !== "opencode") ||
        !(yield* canServe())
      )
        return;
      const harness = fork.driver === "claudeAgent" ? "claude" : fork.driver;
      const source = fork.source.nativeThreadRef?.nativeId;
      const target = fork.target.nativeThreadRef?.nativeId;
      if (source == null || target == null) return;
      const line = yield* Select.loadConfig(servingConfig).pipe(
        Effect.flatMap(Select.prepareGreatLibrary),
      );
      if (line === null) return;
      const reverted = new Set(
        (yield* sql<{ readonly run_id: string }>`SELECT run_id FROM orchestration_v2_projection_runs
      WHERE thread_id = ${fork.sourceThreadId} AND status = 'rolled_back'`).map(
          (row) => row.run_id,
        ),
      );
      const compactions = yield* sql<{
        readonly run_id: string | null;
        readonly started_at: string | null;
      }>`
      SELECT run_id, json_extract(payload_json, '$.startedAt') AS started_at FROM orchestration_v2_projection_turn_items
      WHERE thread_id = ${fork.sourceThreadId} AND provider_thread_id = ${fork.source.id} AND type = 'compaction'`;
      const boundaryAt = DateTime.toEpochMillis(fork.boundaryAt) / 1000;
      state.recordNativeFork({
        harness,
        source,
        target,
        threadId: fork.threadId,
        runId: fork.runId,
        line,
        boundaryAt,
        compactions: compactions.map((row) => ({
          runId: row.run_id,
          startedAt: row.started_at === null ? boundaryAt : Date.parse(row.started_at) / 1000,
        })),
        reverted,
        now: yield* nowSeconds,
        delivery: yield* crypto.uuidV4().pipe(Effect.orDie),
      });
    },
    withFiles,
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD native fork record failed", { cause }),
    ),
  );

  const maxRead = 64 * 1024 * 1024;
  const decodeSeen = Schema.decodeUnknownOption(
    Schema.fromJsonString(Schema.Struct({ seen: Schema.String })),
  );
  const recordEvidence = (
    check: ShownCheck,
    evidence: Shown.Evidence,
    checkedAt: number,
    seen?: string,
    retry = false,
  ) => {
    const { fact, ...detail } = evidence;
    state.recordShown(
      check.delivery,
      fact,
      JSON.stringify({
        v: 1,
        ...detail,
        checked_at: checkedAt,
        ...(seen === undefined ? {} : { seen }),
      }),
      retry
        ? checkedAt + Shown.backoff(checkedAt - check.createdAt)
        : Shown.nextCheck(evidence, checkedAt - check.createdAt, checkedAt),
    );
  };
  // Derive the home from this rollout, not the server's environment: provider instances
  // can have separate homes. Never search ancestor directories for a matching basename.
  const archivedRollout = Effect.fnUntraced(function* (original: string, session: string) {
    if (path.normalize(original) !== original) return;
    const sessions = path.dirname(original).replace(/[/\\]\d{4}[/\\]\d{2}[/\\]\d{2}$/u, "");
    if (path.basename(sessions) !== "sessions") return;
    const dir = path.join(path.dirname(sessions), "archived_sessions");
    const file = path.join(dir, path.basename(original));
    if (!Shown.validPath("codex_rollout", file, session, path)) return;
    if ((yield* fileSystem.lstat(dir)).type !== "Directory") return;
    const stat = yield* fileSystem.lstat(file);
    return stat.type === "File" ? { file, stat } : undefined;
  });
  const checkShown = Effect.gen(function* () {
    const now = yield* nowSeconds;
    const groups = new Map<string, ShownCheck[]>();
    for (const check of state.dueShown(now, 50)) {
      const key = `${check.harness}\0${check.path ?? ""}`;
      const group = groups.get(key);
      if (group === undefined) groups.set(key, [check]);
      else group.push(check);
    }
    let remaining = maxRead;
    for (const group of groups.values()) {
      const source = HARNESSES[group[0]!.harness]?.shownEvidence ?? "none";
      if (source === "none") {
        for (const check of group)
          recordEvidence(check, Shown.unknown(null, "no_evidence_source"), now);
        continue;
      }
      const checks = group.filter((check) => {
        if (Shown.validPath(source, check.path, check.session, path)) return true;
        recordEvidence(check, Shown.unknown(source, "no_transcript"), now);
        return false;
      });
      if (checks.length === 0) continue;
      const original = checks[0]!.path!;
      const archive =
        source === "codex_rollout"
          ? archivedRollout(original, checks[0]!.session)
          : Effect.undefined;
      const transcript = yield* fileSystem.stat(original).pipe(
        Effect.map((stat) => ({ file: original, stat })),
        Effect.catchReason("PlatformError", "NotFound", () => archive),
        Effect.orElseSucceed(() => undefined),
      );
      if (!transcript || transcript.stat.type !== "File") {
        for (const check of checks)
          recordEvidence(check, Shown.unknown(source, "transcript_unreadable"), now);
        continue;
      }
      const { file, stat } = transcript;
      const size = Number(stat.size);
      if (size > maxRead) {
        for (const check of checks)
          recordEvidence(check, Shown.unknown(source, "transcript_too_large"), now);
        continue;
      }
      const stamp = Option.isSome(stat.mtime)
        ? `${Shown.RULE[source]}:${size}:${stat.mtime.value.getTime()}`
        : undefined;
      const changed = checks.filter((check) => {
        const seen = check.shownJson === null ? Option.none() : decodeSeen(check.shownJson);
        if (stamp === undefined || Option.isNone(seen) || seen.value.seen !== stamp) return true;
        state.deferShown(check.delivery, now + Shown.backoff(now - check.createdAt));
        return false;
      });
      if (changed.length === 0) continue;
      if (size > remaining) break; // Unread groups stay oldest due for the next tick.
      remaining -= size; // Reserve the complete stat size before I/O, including failed reads.
      let reading = true;
      yield* Effect.gen(function* () {
        const decoder = new TextDecoder("utf-8", { fatal: true });
        const lines: string[] = [];
        let pending = "";
        let bytes = 0;
        const stream = (name: string) =>
          fileSystem.stream(name, { bytesToRead: size, chunkSize: 1024 * 1024 });
        yield* stream(file).pipe(
          // A move between stat and open may reuse this reservation, never a partial read.
          Stream.catchReason("PlatformError", "NotFound", (reason) =>
            Stream.unwrap(
              Effect.gen(function* () {
                const moved = file === original && bytes === 0 ? yield* archive : undefined;
                if (!moved || Number(moved.stat.size) !== size) return yield* reason;
                return stream(moved.file);
              }),
            ),
          ),
          Stream.runForEach((chunk) =>
            Effect.gen(function* () {
              bytes += chunk.byteLength;
              pending += decoder.decode(chunk, { stream: true });
              const parts = pending.split("\n");
              pending = parts.pop()!;
              lines.push(...parts);
              yield* Effect.yieldNow;
            }),
          ),
        );
        if (bytes !== size) return yield* Effect.fail("incomplete transcript read");
        // A trailing line without a newline is still being written, so it never decides.
        decoder.decode();
        reading = false;
        const claude = source === "claude_request_replay" ? lines.map(Shown.decodeClaudeLine) : [];
        const codex = source === "codex_rollout" ? lines.map(Shown.decodeCodexLine) : [];
        const rivals = new Map<string, Shown.Served[]>();
        for (const check of changed) {
          let sessionRivals = rivals.get(check.session);
          if (sessionRivals === undefined) {
            sessionRivals = state.shownRivals(check.harness, check.session).flatMap((r) => {
              const parsed = Shown.served(r);
              return parsed === null ? [] : [parsed];
            });
            rivals.set(check.session, sessionRivals);
          }
          const delivery = Shown.served(check);
          const result = yield* Effect.try({
            try: () =>
              delivery === null
                ? Shown.unknown(source, "unrecognized_format")
                : source === "claude_request_replay"
                  ? Shown.claudeEvidence(claude, delivery, sessionRivals)
                  : Shown.codexEvidence(codex, delivery, sessionRivals),
            catch: () => new Select.BadEvent({ reason: "Unable to inspect startup evidence." }),
          }).pipe(Effect.option);
          const checkedAt = yield* nowSeconds;
          if (Option.isNone(result)) {
            recordEvidence(
              check,
              Shown.unknown(source, "unrecognized_format"),
              checkedAt,
              undefined,
              true,
            );
            yield* Effect.logWarning("ContextMD shown rule failed", { source });
          } else {
            const evidence = result.value;
            recordEvidence(
              check,
              evidence.fact === "shown" && evidence.consumed.at > checkedAt
                ? Shown.unknown(source, "unrecognized_format", evidence.record)
                : evidence,
              checkedAt,
              stamp,
            );
          }
        }
      }).pipe(
        Effect.catchCause(() =>
          Effect.gen(function* () {
            for (const check of changed)
              recordEvidence(
                check,
                Shown.unknown(source, reading ? "transcript_unreadable" : "unrecognized_format"),
                now,
                undefined,
                true,
              );
            yield* Effect.logWarning("ContextMD shown group failed", {
              source,
              checks: changed.length,
            });
          }),
        ),
      );
    }
  }).pipe(Effect.catchCause(() => Effect.logWarning("ContextMD shown sweep failed")));

  yield* ServerActivation.forkParked(checkShown.pipe(Effect.repeat(Schedule.spaced("30 seconds"))));

  yield* ServerActivation.forkParked(
    Effect.gen(function* () {
      let lastPrunedAt = 0;
      let pruneBacklog = false;
      yield* nowSeconds.pipe(
        Effect.flatMap((now) =>
          Effect.sync(() => {
            state.heartbeat(now);
            state.releaseStale(now);
            if (stage1?.config.mode === "serve") activeCue?.client.prune();
            shadow?.client.prune();
            if (pruneBacklog || now - lastPrunedAt >= PRUNE_INTERVAL_SECONDS) {
              const deleted = state.pruneOld(now);
              lastPrunedAt = now;
              const stats = stage1?.prune(now);
              pruneBacklog = deleted >= 2000 || stats?.backlog === true;
              return stats;
            }
            return undefined;
          }),
        ),
        Effect.flatMap((stats) =>
          stats
            ? (stats.throttled ? Effect.logWarning : Effect.logInfo)(
                "ContextMD observations",
                stats,
              )
            : Effect.void,
        ),
        Effect.andThen(pruneStore()),
        Effect.andThen(Effect.suspend(() => settleLate())),
        Effect.repeat(Schedule.spaced("30 seconds")),
      );
    }),
  );
  // An unavailable Cue service is probed until it answers again.
  yield* ServerActivation.forkParked(
    Effect.gen(function* () {
      const trial = shadow?.client;
      if (trial && !trial.isAvailable()) yield* Effect.promise(() => trial.probe());
      const current = activeCue;
      if (!current || current.client.isAvailable()) return;
      const config = yield* Select.loadConfig(servingConfig, configCache);
      if (current !== activeCue) return;
      if (config.cueUrl !== current.url) {
        activeCue = undefined;
        return;
      }
      yield* Effect.promise(() => current.client.probe());
    }).pipe(
      Effect.catchCause((cause) => Effect.logWarning("ContextMD Cue probe failed", { cause })),
      Effect.repeat(Schedule.spaced(`${PROBE_SECONDS} seconds`)),
    ),
  );

  const rememberJoinedRun = (session: string, runId: string, threadId: string) => {
    if (recentJoinedRuns.size >= 1024) {
      const oldest = recentJoinedRuns.keys().next().value;
      if (oldest !== undefined) recentJoinedRuns.delete(oldest);
    }
    recentJoinedRuns.set(session, {
      runId,
      threadId,
      seenAtMs: clock.currentTimeMillisUnsafe(),
    });
  };
  const resolveRun = Effect.fnUntraced(
    function* (session: string, kind?: string) {
      const rows = yield* sql<{ readonly run_id: string; readonly thread_id: string }>`
        SELECT DISTINCT run_id, thread_id FROM orchestration_v2_projection_run_attempts
        WHERE json_valid(payload_json) AND status = 'running' AND json_extract(payload_json, '$.nativeThreadId') = ${session}`;
      if (rows.length > 1) return { type: "ambiguous" } as RunJoin;
      if (rows.length === 1) {
        rememberJoinedRun(session, rows[0]!.run_id, rows[0]!.thread_id);
        return { type: "run", runId: rows[0]!.run_id, threadId: rows[0]!.thread_id } as RunJoin;
      }
      // Stop (`before_done`) hooks can arrive just after the run attempt completes.
      if (kind === "before_done") {
        const nowMs = clock.currentTimeMillisUnsafe();
        const recent = recentJoinedRuns.get(session);
        if (recent !== undefined && nowMs - recent.seenAtMs <= BEFORE_DONE_GRACE_MS) {
          const runRows = yield* sql<{
            readonly status: string;
            readonly completed_at: string | null;
          }>`SELECT status, completed_at FROM orchestration_v2_projection_runs WHERE run_id = ${recent.runId} LIMIT 1`;
          const runRow = runRows[0];
          if (
            runRow !== undefined &&
            (runRow.status === "running" ||
              (runRow.completed_at !== null &&
                nowMs - Date.parse(runRow.completed_at) <= BEFORE_DONE_GRACE_MS))
          ) {
            return { type: "run", runId: recent.runId, threadId: recent.threadId } as RunJoin;
          }
        }
        const recentAttempts = yield* sql<{
          readonly run_id: string;
          readonly thread_id: string;
          readonly completed_at: string | null;
        }>`
          SELECT run_id, thread_id, json_extract(payload_json, '$.completedAt') AS completed_at
          FROM orchestration_v2_projection_run_attempts
          WHERE json_valid(payload_json) AND json_extract(payload_json, '$.nativeThreadId') = ${session}
            AND json_extract(payload_json, '$.completedAt') IS NOT NULL
          ORDER BY rowid DESC
          LIMIT 64
        `;
        const inGrace = recentAttempts.filter(
          (row) =>
            row.completed_at !== null &&
            nowMs - Date.parse(row.completed_at) <= BEFORE_DONE_GRACE_MS,
        );
        const uniqueRuns = new Map(inGrace.map((row) => [row.run_id, row.thread_id] as const));
        if (uniqueRuns.size === 1) {
          const [runId, threadId] = [...uniqueRuns.entries()][0]!;
          rememberJoinedRun(session, runId, threadId);
          return { type: "run", runId, threadId } as RunJoin;
        }
      }
      return { type: "unjoined" } as RunJoin;
    },
    Effect.orElseSucceed((): RunJoin => ({ type: "unjoined" })),
  );

  /**
   * The run a call's result belongs to: the one its PreToolUse came in at, while that run is still
   * this session's. A call can outlive its run (a background command) and report during a newer one;
   * `historical` then says the session runs another.
   */
  const callOrigin = Effect.fnUntraced(
    function* (harness: string, session: string, call: string) {
      let runs: ReadonlyArray<{ readonly runId: string; readonly threadId: string }> =
        state.callRuns(harness, session, call);
      // A PreToolUse cut before it joined (a slow Library load) names no run. The call's own
      // projected item does, when it alone matches in this session's threads.
      if (runs.length === 0) {
        const [item] = yield* sql<{
          readonly runs: number;
          readonly runId: string | null;
          readonly threadId: string | null;
        }>`
          SELECT count(DISTINCT run_id || char(0) || thread_id) AS runs,
            min(run_id) AS runId, min(thread_id) AS threadId
          FROM orchestration_v2_projection_turn_items
          WHERE thread_id IN (SELECT thread_id FROM orchestration_v2_projection_run_attempts
              WHERE json_valid(payload_json) AND json_extract(payload_json, '$.nativeThreadId') = ${session})
            AND ${sql.literal(tools)} AND json_valid(payload_json)
            AND ${sql.literal(toolId)} = ${call} AND +run_id IS NOT NULL`;
        if (item?.runs !== 1 || item.runId === null || item.threadId === null) return null;
        runs = [{ runId: item.runId, threadId: item.threadId }];
      }
      if (runs.length !== 1) return null;
      const { runId, threadId } = runs[0]!;
      const [row] = yield* sql<{ readonly running: number | null }>`
        SELECT max(status = 'running') AS running FROM orchestration_v2_projection_run_attempts
        WHERE json_valid(payload_json) AND json_extract(payload_json, '$.nativeThreadId') = ${session}
          AND run_id = ${runId} AND thread_id = ${threadId}`;
      if (row?.running == null) return null;
      return {
        join: { type: "run", runId, threadId } as Extract<RunJoin, { type: "run" }>,
        historical: row.running !== 1,
      };
    },
    Effect.orElseSucceed(() => null),
  );

  let startupWake = yield* Deferred.make<void>();
  const wakeStartupPruner = Effect.suspend(() => {
    const current = startupWake;
    return Deferred.succeed(current, undefined).pipe(Effect.asVoid);
  });
  const pruneStartups = (now: number) =>
    Effect.sync(() => {
      for (const [delivery, entry] of startups) {
        if (now - entry.receivedAt >= STARTUP_TTL_SECONDS) {
          startups.delete(delivery);
        }
      }
    });
  yield* ServerActivation.forkParked(
    Effect.forever(
      Effect.gen(function* () {
        if (startups.size === 0) {
          const wait = yield* Deferred.make<void>();
          startupWake = wait;
          if (startups.size === 0) {
            yield* Deferred.await(wait);
          }
          return;
        }
        const now = yield* nowSeconds;
        yield* pruneStartups(now);
        if (startups.size === 0) return;
        let earliest = Number.POSITIVE_INFINITY;
        for (const entry of startups.values()) {
          if (entry.receivedAt < earliest) earliest = entry.receivedAt;
        }
        const remainingSeconds = Math.max(1, Math.ceil(earliest + STARTUP_TTL_SECONDS - now));
        yield* Effect.sleep(Duration.seconds(remainingSeconds));
      }),
    ),
  );

  const isKeepWarm = (runId: string) =>
    sql<{ readonly id: string | null }>`SELECT json_extract(payload_json, '$.userMessageId') AS id
        FROM orchestration_v2_projection_runs WHERE run_id = ${runId}`.pipe(
      Effect.map(([row]) => typeof row?.id === "string" && isKeepWarmPingMessage({ id: row.id })),
      Effect.orElseSucceed(() => false),
    );

  // Codex can send only the output. Use a unique projection already visible at the
  // hook, never wait for the command to be projected or borrow another attempt's exit.
  // `pending`: no item, or one still running; `unknown`: finished without an exit code, or not unique.
  const projectedExit = (
    join: Extract<RunJoin, { type: "run" }>,
    turn: string | null,
    call: string,
  ) =>
    sql<{ readonly code: number | null; readonly status: string }>`
      SELECT json_extract(payload_json, '$.exitCode') AS code, status
      FROM orchestration_v2_projection_turn_items
      WHERE thread_id = ${join.threadId} AND run_id = ${join.runId}
        AND ${sql.literal(tools)} AND json_valid(payload_json)
        AND ${sql.literal(toolId)} = ${call} AND type = 'command_execution'
        AND (${turn} IS NULL OR provider_turn_id = ${turn})
      LIMIT 2`.pipe(
      Effect.map((rows): "failed" | "passed" | "pending" | "unknown" => {
        const row = rows.length > 1 ? null : rows[0];
        if (row === null) return "unknown";
        if (row === undefined) return "pending";
        if (typeof row.code === "number") return row.code === 0 ? "passed" : "failed";
        return TERMINAL.has(row.status) ? "unknown" : "pending";
      }),
      Effect.orElseSucceed(() => "unknown" as const),
    );

  const threadDirectory = (threadId: string) =>
    sql<{ readonly directory: string | null }>`
      SELECT COALESCE(json_extract(t.payload_json, '$.worktreePath'), p.workspace_root) AS directory
      FROM orchestration_v2_projection_threads t JOIN projection_projects p ON p.project_id = t.project_id
      WHERE t.thread_id = ${threadId} AND t.deleted_at IS NULL AND p.deleted_at IS NULL`.pipe(
      Effect.map((rows) => rows[0]?.directory ?? null),
      Effect.orElseSucceed(() => null),
    );

  /**
   * Look up the projected turn item of each settled deny in this session: its output is
   * the text the model saw for that call (Claude Code, Grok). Another hook's deny on the
   * same call replaces ours there.
   */
  const checkDenies = Effect.fn("ContextmdServing.checkDenies")(
    function* (harness: string, session: string, threadId: string) {
      const pending = state.pendingChecks(harness, session);
      if (pending.length === 0) return;
      const toolUseIds = [...new Set(pending.map((check) => check.toolUseId))];
      const rows = yield* sql<{
        readonly native_id: string;
        readonly type: string;
        readonly status: string;
        readonly payload_json: string;
      }>`
        SELECT ${sql.literal(toolId)} AS native_id, type, status, payload_json
        FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${threadId}
          AND ${sql.literal(tools)}
          AND json_valid(payload_json)
          AND ${sql.literal(toolId)} IN ${sql.in(toolUseIds)}`;
      const byNativeId = new Map<
        string,
        { readonly type: string; readonly status: string; readonly payload_json: string }
      >();
      for (const row of rows) {
        if (!byNativeId.has(row.native_id)) byNativeId.set(row.native_id, row);
      }
      const results = pending.map((check) => {
        const row = byNativeId.get(check.toolUseId);
        return {
          claim: check.claim,
          output: row === undefined ? null : shownOutput(row),
        };
      });
      state.applyChecks(results, yield* nowSeconds);
    },
    Effect.catchCause((cause) => Effect.logWarning("ContextMD deny check failed", { cause })),
  );

  /**
   * The thread's items Cue's window is built from, oldest first. The window needs the last few user
   * messages and the agent's replies between them, then the agent's work since the current message, so
   * each part is read with its own bound: however long a turn runs, its user message stays in.
   */
  const transcript = Effect.fn("ContextmdServing.transcript")(function* (threadId: string) {
    const users = yield* sql<TranscriptRow>`
        SELECT ordinal, type, payload_json FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${threadId} AND type = 'user_message'
        ORDER BY ordinal DESC LIMIT ${TRANSCRIPT_USERS}`;
    if (users.length === 0) return [];
    const first = users.at(-1)!.ordinal;
    const current = users[0]!.ordinal;
    const replies = yield* sql<TranscriptRow>`
        SELECT ordinal, type, payload_json FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${threadId} AND type = 'assistant_message'
          AND ordinal > ${first} AND ordinal < ${current}
        ORDER BY ordinal DESC LIMIT ${TRANSCRIPT_REPLIES}`;
    const since = yield* sql<TranscriptRow>`
        SELECT ordinal, type, payload_json FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${threadId} AND ordinal > ${current} AND type IN ('assistant_message',
          'command_execution', 'dynamic_tool', 'file_change', 'file_search', 'web_search')
        ORDER BY ordinal DESC LIMIT ${TRANSCRIPT_SINCE}`;
    return transcriptItems(
      [...users, ...replies, ...since].toSorted((a, b) => a.ordinal - b.ordinal),
    );
  });

  /** Ask Cue about this moment, when Cue is configured and the moment is one it scores at. */
  const askCue = Effect.fn("ContextmdServing.askCue")(
    function* (
      harness: string,
      selection: Selection,
      threadId: string,
      config: Select.ServingConfig,
      library: Store.Library,
      capture: HookSnapshot | null,
      project: string | null,
      handoff: Handoff,
      arrival: number,
      waitUntil: number,
      enterPhase: (phase: "cue_window" | "cue_wait") => void,
    ) {
      const m = selection.moment;
      if (
        config.cueUrl === null ||
        (library.cue.length === 0 &&
          (!stage1 || (m.kind === "tool_result" && stage1.config.mode === "log")))
      )
        return null;
      const key = `${harness}\0${m.session}\0${m.tool_use_id ?? ""}`;
      if (stage1 && m.kind === "tool_failure" && m.tool_use_id !== null) {
        if (stage1.config.mode === "serve") activeCue?.client.dropReserved(key);
        shadow?.client.dropReserved(key);
      }
      const allowPreTool = config.cuePreTool === true;
      if (m.kind === "pre_tool" || m.kind === "tool_result") {
        if (!allowPreTool) return null;
      } else if (m.kind === "tool_failure") {
        if (selection.candidates.some((c) => !tooLateAfterAction(c))) return null;
      } else if (m.kind !== "user_message") {
        return null;
      }
      if (m.kind !== "user_message" && m.tool_use_id === null) return null;
      const client = cueClient(config.cueUrl);
      const paired = (m.kind === "tool_result" || m.kind === "pre_tool") && stage1?.paired(key);
      const request = (kind: string) =>
        Effect.suspend(() => {
          enterPhase("cue_window");
          return transcript(threadId);
        }).pipe(
          Effect.map((items) => ({
            items,
            moment: {
              kind,
              ...(m.call ? { call: m.call } : {}),
              ...(m.output ? { output: m.output } : {}),
            },
            entries: library.cue.map(scoreEntry),
          })),
        );
      // The wait is whatever the moment's budget still leaves.
      const left = Effect.map(nowSeconds, (now) =>
        Math.max(0, Math.round((waitUntil - now) * 1000)),
      );
      let reply: CueReply;
      if (m.kind === "tool_result") {
        const wait = Math.min(COLLECT_MS, yield* left);
        enterPhase("cue_wait");
        const trial = paired ? stage1?.obs : undefined;
        // Count readiness from arrival, without shortening the authoritative legacy wait.
        const deadline = Math.round(Math.min(arrival * 1000 + COLLECT_MS, waitUntil * 1000));
        if (trial) {
          trial.count("trial_collect");
          shadowClient(config.cueUrl).observe(key, deadline, (ok) =>
            trial.count(ok ? "trial_shadow_ok" : "trial_shadow_miss"),
          );
        }
        reply = yield* Effect.promise(() =>
          stage1?.config.mode === "serve" && client.hasReserved(key)
            ? client.collectReserved(key, wait)
            : client.collect(
                key,
                wait,
                trial && {
                  deadline,
                  record: (ok) => trial.count(ok ? "trial_legacy_ok" : "trial_legacy_miss"),
                },
              ),
        );
      } else {
        if (m.kind === "tool_failure") client.drop(key);
        const pins = m.kind === "pre_tool" ? handoff.pins : stage1?.procedures(library);
        if (m.kind === "pre_tool" && stage1?.config.mode === "serve") {
          if (pins) client.drop(key);
          if (!pins || !capture) client.dropReserved(key);
        }
        if (!pins && library.cue.length === 0) return null;
        const available = client.isAvailable();
        const req = available
          ? yield* request(m.kind)
          : { items: [], entries: [], moment: { kind: m.kind } };
        let served: CueReply | undefined;
        if (stage1 && pins && capture && !("query_status" in capture)) {
          const { hook, c, cutoff_source } = capture;
          const { telemetry, mode } = stage1.config;
          const pre = m.kind === "pre_tool";
          const beforeReserve = clock.monotonicTimeNanosUnsafe();
          const trial = pre
            ? paired
            : mode === "log" && (yield* Random.next) < telemetry.log_stage2_sample;
          const sampled =
            !pre ||
            stage1.obs.samplePreTool(
              telemetry.pre_tool_sample,
              yield* Random.next,
              hook.arrival_ms / 1000,
            );
          if (mode === "serve" || trial || sampled) {
            const plan = stage1.plan({
              sampled,
              position: {
                ...hook,
                receivedAt: hook.arrival_ms / 1000,
                holdout: isHoldout(harness, m.session),
                c,
                cutoff_source,
                build: () => stage1.hooks.build(capture),
              },
              pins,
              project,
              legacy: config,
            });
            if (mode === "log" || pre) {
              const live = mode === "serve";
              const slots = live ? client : shadowClient(config.cueUrl);
              if (!live) handoff.attach = plan.attach;
              handoff.cont = slots.reserve(
                pre ? key : plan.obsId,
                (signal) => plan.score(req, live || trial ? slots : null, 1500, signal),
                plan.cancel,
                pre && (live || !!trial),
              );
              if (live) served = { status: "started", ms: null, waitMs: 0 };
            } else {
              const wait = yield* left;
              enterPhase("cue_wait");
              served = yield* Effect.promise((signal) => plan.score(req, client, wait, signal));
            }
          }
          if (pre)
            handoff.captureMs =
              (handoff.captureMs ?? 0) +
              Number(clock.monotonicTimeNanosUnsafe() - beforeReserve) / 1e6;
        } else if (pins && stage1?.config.mode === "serve") {
          served = { status: "not_called", ms: null, waitMs: 0 };
        }
        if (served) reply = served;
        else if (!available) {
          const skipped = { status: "not_called", ms: null, waitMs: 0 } as const;
          reply = m.kind === "pre_tool" ? client.start(key, req, !!paired) : skipped;
          return { moment: { reply, candidates: [] }, owners: library.owners };
        } else if (!req.items.some(([kind]) => kind === "user")) {
          // Nothing to score: the thread has no user message (a session started outside Chromeria).
          reply = { status: "no_window", ms: null, waitMs: 0 };
        } else if (m.kind === "pre_tool") {
          enterPhase("cue_wait");
          reply = client.start(key, req, !!paired);
        } else {
          const wait = yield* left;
          enterPhase("cue_wait");
          reply = yield* Effect.promise(() => client.score(req, wait));
        }
      }
      const policy = reply.snapshot?.policy ?? resolvePolicy(reply, config);
      return {
        moment: {
          reply,
          policy,
          ...(reply.snapshot?.obsId ? { obsId: reply.snapshot.obsId } : {}),
          candidates: (reply.snapshot?.cueSet ?? library.cue).map((e) =>
            Select.cueCandidate(e, selection.profile, reply.scores?.[e.id] ?? -Infinity, policy),
          ),
        } satisfies CueMoment,
        owners: library.owners,
      };
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD Cue request failed", { cause }).pipe(
        Effect.as({
          moment: {
            reply: { status: "error", ms: null, waitMs: null },
            candidates: [],
          } satisfies CueMoment,
          owners: {},
          failed: true as const,
        }),
      ),
    ),
  );

  const workMoment: (
    handoff: Handoff,
    request: MomentRequest,
    mode?:
      | { readonly type: "hook" }
      | {
          readonly type: "retained_startup";
          readonly runId: string;
          readonly receivedAt: number;
        }
      | { readonly type: "late_result"; readonly receivedAt: number },
  ) => Effect.Effect<MomentResponse> = Effect.fn("ContextmdServing.serveMoment")(
    function* (
      handoff: Handoff,
      request: MomentRequest,
      mode:
        | { readonly type: "hook" }
        | {
            readonly type: "retained_startup";
            readonly runId: string;
            readonly receivedAt: number;
          }
        | { readonly type: "late_result"; readonly receivedAt: number } = { type: "hook" },
    ) {
      let startup: PendingStartup | undefined;
      let waitedForRecovery = false;
      yield* Effect.addFinalizer(() =>
        startup === undefined ? Effect.void : Deferred.succeed(startup.finished, undefined),
      );
      const startedAt = yield* nowSeconds;
      const receivedAt = mode.type === "hook" ? startedAt : mode.receivedAt;
      const phaseClock = yield* Clock.Clock;
      let phase: MomentPhase = "authorization";
      let phaseStarted = phaseClock.monotonicTimeNanosUnsafe();
      const completed: Partial<Record<MomentPhase, number>> = {};
      // Phase intervals include scheduling and local work until the next operation starts. The
      // timeout reason reports the pending operation, not whether its delay was I/O or queueing.
      const enterPhase = (next: MomentPhase) => {
        if (next === phase) return;
        const now = phaseClock.monotonicTimeNanosUnsafe();
        completed[phase] = (completed[phase] ?? 0) + Number(now - phaseStarted) / 1_000_000;
        phase = next;
        phaseStarted = now;
      };
      const during = <A, E, R>(next: MomentPhase, effect: Effect.Effect<A, E, R>) =>
        Effect.suspend(() => {
          enterPhase(next);
          return effect;
        });
      const unserved = (status: Unserved["status"], extra: Partial<Unserved> = {}) =>
        nowSeconds.pipe(
          Effect.map((now) => {
            state.logUnserved({
              harness: request.harness ?? null,
              delivery: request.delivery ?? null,
              status,
              now,
              startedAt: stage1 ? receivedAt : startedAt,
              ...extra,
            });
          }),
        );
      // Everything from arrival to the decision, authentication included, must leave the reply its
      // reserve; past that the moment is cut and not served.
      const workBy = startedAt + (MOMENT_BUDGET_MS - REPLY_RESERVE_MS) / 1000;
      const workLeft = Math.max(0, Math.round((workBy - (yield* nowSeconds)) * 1000));
      // What the moment knew of itself when it was cut, so its log row reads like any other.
      let known: Partial<Unserved> = {};
      let extraMs = 0;
      let capture: HookSnapshot | null = null;
      let project: string | null = null;
      let owner: Effect.Success<ReturnType<typeof readOwner>> = null;
      // The run came from the call's own PreToolUse, not the session's running attempt.
      let originated = false;
      // That run has ended while the session runs another.
      let historical = false;
      const prepared = yield* Effect.gen(function* () {
        if (!(yield* during("authorization", request.authorized))) {
          yield* unserved("unauthorized");
          return { reply: { status: 401 } as const };
        }
        const { delivery, harness } = request;
        if (delivery === undefined || harness === undefined) {
          yield* unserved("bad_request");
          return { reply: { status: 400 } as const };
        }
        if (request.pointerDelivery === delivery || request.pointerDelivery === "") {
          yield* unserved("bad_request");
          return { reply: { status: 400 } as const };
        }
        if (yield* during("off_flag", fileSystem.exists(path.join(dir, "off"))))
          return { reply: { status: 204 } as const };
        enterPhase("request");
        if (request.contentLength !== undefined && request.contentLength > MAX_BODY_BYTES) {
          yield* unserved("oversize");
          return { reply: { status: 204 } as const };
        }
        const replay = state.replayed(delivery, request.pointerDelivery);
        if (replay !== undefined) return { reply: replay };
        if (!mapped) {
          yield* unserved("unmapped");
          return { reply: { status: 204 } as const };
        }
        const body = yield* during("body", request.body);
        if (body === null || Buffer.byteLength(body, "utf8") > MAX_BODY_BYTES) {
          yield* unserved("oversize");
          return { reply: { status: 204 } as const };
        }
        const raw = decodeJson(body);
        if (Option.isNone(raw)) {
          yield* unserved("bad_event", { reason: "json" });
          return { reply: { status: 204 } as const };
        }
        if (Select.ignoreEvent(harness, raw.value)) return { reply: { status: 204 } as const };
        // Known before any file is read; an event it rejects is reported by selection below.
        const eventIdentity = yield* during(
          "identity",
          Effect.option(Select.identify(harness, raw.value)),
        );
        if (Option.isSome(eventIdentity)) {
          const { kind, session, toolUseId, source } = eventIdentity.value;
          known = { kind, session, toolUseId, ...(kind === "session_start" ? { source } : {}) };
          // A held agy result is served first, so its carry reaches this session's next model call.
          if (mode.type === "hook" && lateResults.size > 0)
            yield* during("late_results", settleLate(session));
        }
        const selected = yield* during(
          "config",
          Select.loadConfig(servingConfig, configCache),
        ).pipe(
          Effect.flatMap((config) =>
            Effect.gen(function* () {
              let identity = Option.isSome(eventIdentity)
                ? eventIdentity.value
                : yield* Select.identify(harness, raw.value);
              const join = yield* during(
                "run_join",
                Effect.gen(function* () {
                  if (
                    (identity.kind === "tool_result" || identity.kind === "tool_failure") &&
                    identity.toolUseId !== null
                  ) {
                    const origin = yield* callOrigin(harness, identity.session, identity.toolUseId);
                    if (origin !== null) {
                      originated = true;
                      historical = origin.historical;
                      return origin.join;
                    }
                  }
                  let join = yield* resolveRun(identity.session, identity.kind);
                  if (
                    mode.type !== "hook" ||
                    join.type !== "unjoined" ||
                    (identity.kind !== "session_start" && identity.kind !== "user_message")
                  )
                    return join;
                  const starting = yield* sql`SELECT 1 FROM orchestration_v2_projection_runs
                  WHERE status = 'starting' LIMIT 1`;
                  if (starting.length === 0)
                    return yield* resolveRun(identity.session, identity.kind);
                  yield* pruneStartups(startedAt);
                  startup = startups.get(delivery);
                  if (startup === undefined) {
                    const bytes = Buffer.byteLength(body, "utf8");
                    while (
                      startups.size >= STARTUP_LIMIT ||
                      [...startups.values()].reduce((sum, e) => sum + e.bytes, bytes) >
                        STARTUP_BYTES
                    ) {
                      const oldest = startups.entries().next().value;
                      if (oldest === undefined) break;
                      startups.delete(oldest[0]);
                    }
                    startup = {
                      session: identity.session,
                      bytes,
                      receivedAt: startedAt,
                      phase: "waiting",
                      registeredRunId: null,
                      request: {
                        ...request,
                        authorized: Effect.succeed(true),
                        body: Effect.succeed(body),
                      },
                      finished: yield* Deferred.make<void>(),
                      write: Promise.withResolvers<CancelReason | null>(),
                    };
                    startups.set(delivery, startup);
                    yield* wakeStartupPruner;
                  }
                  // Retain before rechecking so a concurrent registration cannot be missed.
                  // No exact identity means we cannot distinguish an outside hook from startup.
                  join = yield* resolveRun(identity.session, identity.kind);
                  return join;
                }),
              );
              if (
                join.type !== "run" &&
                identity.kind === "session_start" &&
                identity.source === "clear"
              ) {
                stage1?.clear(harness, identity.session, receivedAt);
              }
              if (startup !== undefined && join.type === "unjoined")
                return {
                  type: "retained" as const,
                  status: "unjoined" as const,
                  reason: "awaiting_registration",
                };
              if (join.type !== "run") {
                return {
                  type: "unjoined" as const,
                  status: join.type,
                  reason: undefined,
                };
              }
              if (identity.kind === "tool_result" || identity.kind === "tool_failure") {
                owner = yield* readOwner(sql, identity.session, join.runId, join.threadId);
                // The active attempt can be a newer run's; the call's own projected command then owns it.
                if (owner === null && originated && identity.toolUseId !== null)
                  owner = yield* callOwner(
                    sql,
                    identity.session,
                    join.runId,
                    join.threadId,
                    identity.toolUseId,
                  );
              }
              // Codex may report no failure at all. Antigravity's head-truncated output drops
              // its "Command exited with code N." status line while `error` stays empty; a printed
              // exit may already have made it a failure whose reads still count.
              const unreported =
                harness === "codex"
                  ? identity.kind === "tool_result" && identity.failed === null
                  : harness === "antigravity" &&
                    (identity.kind === "tool_result" || identity.kind === "tool_failure") &&
                    identity.failed !== true;
              const exit =
                unreported && identity.toolUseId !== null
                  ? yield* projectedExit(join, owner?.providerTurnId ?? null, identity.toolUseId)
                  : null;
              if (exit === "failed") {
                identity = { ...identity, kind: "tool_failure", failed: true };
                known = { ...known, kind: identity.kind };
              } else if (
                exit === "pending" &&
                identity.exitUnknown &&
                mode.type === "hook" &&
                lateResults.size < LATE_LIMIT &&
                [...lateResults.values()].reduce((sum, l) => sum + l.bytes, 0) +
                  Buffer.byteLength(body, "utf8") <=
                  LATE_BYTES
              ) {
                // agy shows a PostToolUse nothing, so it loses no reply while it waits.
                lateResults.set(delivery, {
                  session: identity.session,
                  join,
                  turn: owner?.providerTurnId ?? null,
                  call: identity.toolUseId!,
                  request: {
                    ...request,
                    authorized: Effect.succeed(true),
                    body: Effect.succeed(body),
                  },
                  bytes: Buffer.byteLength(body, "utf8"),
                  receivedAt,
                });
                return { type: "late" as const };
              }
              const capturePosition = (
                stage: Stage1,
                kind: "user_message" | "tool_failure" | "pre_tool",
              ) => {
                const position = stage.hooks.capture({
                  harness,
                  session: identity.session,
                  arrival_ms: Math.round(receivedAt * 1000),
                  epoch: state.currentEpoch(harness, identity.session),
                  ...(kind === "user_message"
                    ? { kind }
                    : kind === "tool_failure" && historical
                      ? { kind, toolUseId: identity.toolUseId!, run: join.runId }
                      : { kind, toolUseId: identity.toolUseId! }),
                });
                if ("query_status" in position) stage.obs.count(position.query_status);
                else if (position.thread === join.threadId && position.active.run === join.runId) {
                  capture = position;
                  if (position.cutoff_source === "arrival") stage.obs.count("arrival");
                }
              };
              if (
                stage1 &&
                config.cueUrl &&
                (identity.kind === "user_message" ||
                  (identity.kind === "tool_failure" && identity.toolUseId !== null)) &&
                !(yield* isKeepWarm(join.runId))
              )
                capturePosition(stage1, identity.kind);
              // Registration returns before recovery. The first subsequent hook waits here,
              // inside its own budget; neither the original hook nor recovery waits on itself.
              if (mode.type === "hook" && startup === undefined) {
                const recovery = recovering.get(identity.session);
                if (recovery?.runId === join.runId) {
                  waitedForRecovery = true;
                  yield* Deferred.await(recovery.ready);
                }
              }
              // `before_done` and `before_model_call` never match exact keys, session_start files,
              // or Cue; skip store I/O.
              if (identity.kind === "before_done" || identity.kind === "before_model_call") {
                const selection = yield* during(
                  "selection",
                  Select.select(harness, raw.value, config, EMPTY_LIBRARY, identity),
                );
                return {
                  type: "selected" as const,
                  selection,
                  config,
                  library: EMPTY_LIBRARY,
                  join,
                };
              }
              const directory = yield* during("project_directory", threadDirectory(join.threadId));
              const checkout =
                directory === null
                  ? null
                  : yield* during("satrapy_discovery", cachedLibraryDir(directory));
              project = checkout?.library ?? null;
              const sources = [
                ...(checkout === null
                  ? []
                  : [{ directory: checkout.library, registered: false, root: checkout.root }]),
                ...config.exactKeys.map((directory) => ({
                  directory,
                  registered: true,
                  exactOnly: true,
                })),
                ...config.cue.map((directory) => ({ directory, registered: true })),
              ];
              const library = yield* during("library_load", cachedLoadStore(sources));
              if (
                stage1 &&
                config.cueUrl &&
                config.cuePreTool &&
                identity.kind === "pre_tool" &&
                identity.toolUseId !== null &&
                !(yield* isKeepWarm(join.runId))
              ) {
                const beforeCapture = clock.monotonicTimeNanosUnsafe();
                try {
                  handoff.pins = stage1.procedures(library);
                  if (handoff.pins) capturePosition(stage1, "pre_tool");
                } finally {
                  handoff.captureMs =
                    Number(clock.monotonicTimeNanosUnsafe() - beforeCapture) / 1e6;
                }
              }
              const selection = yield* during(
                "selection",
                Select.select(harness, raw.value, config, library, identity),
              );
              return { type: "selected" as const, selection, config, library, join };
            }),
          ),
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
          Effect.provideService(SecureRandom.SecureRandom, crypto),
          Effect.provideService(Digest.Digest, digest),
          Effect.catchTags({
            ContextmdBadConfig: (e) =>
              Effect.succeed({
                type: "error" as const,
                status: "bad_config" as const,
                reason: e.reason,
              }),
            ContextmdBadEvent: (e) =>
              Effect.succeed({
                type: "error" as const,
                status: "bad_event" as const,
                reason: e.reason,
              }),
          }),
        );
        if (selected.type === "late") return { reply: { status: 204 } as const };
        if (selected.type !== "selected") {
          yield* unserved(selected.status, {
            ...known,
            ...(selected.reason === undefined ? {} : { reason: selected.reason }),
          });
          return {
            reply: { status: 204 } as const,
            retainStartup: selected.type === "retained",
          };
        }
        let selection: Selection = selected.selection;
        let join: RunJoin = selected.join;
        const configured = yield* during(
          "pointer_configured",
          withFiles(Select.configuredGreatLibrary(selected.config)),
        );
        if (configured !== null) {
          const m = selection.moment;
          const epoch = state.epochAfter(harness, selection);
          const eligible =
            (m.kind === "user_message" && selection.profile.delivering.includes(m.kind)) ||
            (m.kind === "session_start" &&
              m.source !== null &&
              selection.profile.new_epoch_sources.includes(m.source)) ||
            (m.kind === "compaction" && selection.profile.templates.pointer !== undefined);
          let candidate: Selection["greatLibrary"] = null;
          if (harness === "grok" && m.kind === "compaction") candidate = configured;
          else if (
            join.type === "run" &&
            eligible &&
            state.greatLibraryOwed(harness, m.session, epoch)
          ) {
            candidate = yield* during(
              "pointer_prepare",
              withFiles(Select.prepareGreatLibrary(selected.config)),
            );
            if (candidate === null)
              selection = {
                ...selection,
                notes: [
                  ...selection.notes,
                  {
                    matcher: "great_library",
                    entry: configured.entry,
                    outcome: "not_on_machine",
                  },
                ],
              };
          }
          selection = {
            ...selection,
            greatLibrary: candidate,
            greatLibraryBytes: Buffer.byteLength(Select.greatLibraryText(configured.text), "utf8"),
          };
        }
        if (join.type === "run") known = { ...known, threadId: join.threadId, runId: join.runId };
        let readChecks: ReadonlyArray<ReadCheck> = [];
        let cue: CueMoment | null = null;
        if (join.type === "run") {
          yield* during(
            "deny_checks",
            checkDenies(harness, selection.moment.session, join.threadId),
          );
          readChecks = yield* during(
            "read_checks",
            checkReads(
              sql,
              selection.moment.session,
              join.threadId,
              state.pendingReads(harness, selection.moment.session),
            ),
          );
          // A recovered startup keeps the short limit: the run's next hook waits for it.
          if (mode.type === "hook" && selection.moment.kind === "user_message")
            extraMs = USER_MESSAGE_EXTRA_MS;
          const asked = yield* askCue(
            harness,
            selection,
            join.threadId,
            selected.config,
            selected.library,
            capture,
            project,
            handoff,
            startedAt,
            workBy + (extraMs - CUE_MARGIN_MS) / 1000,
            enterPhase,
          ).pipe(
            Effect.provideService(FileSystem.FileSystem, fileSystem),
            Effect.provideService(Path.Path, path),
            Effect.provideService(SecureRandom.SecureRandom, crypto),
            Effect.provideService(Digest.Digest, digest),
          );
          if (asked !== null) {
            if ("failed" in asked) {
              handoff.cont?.cancel("pre_return_error");
              delete handoff.cont;
            }
            cue = asked.moment;
            selection = { ...selection, owners: { ...selection.owners, ...asked.owners } };
          }
        }
        if (mode.type === "retained_startup" || startup !== undefined || waitedForRecovery) {
          const current = yield* during("run_join", resolveRun(selection.moment.session));
          const now = yield* nowSeconds;
          if (
            join.type !== "run" ||
            current.type !== "run" ||
            current.runId !== join.runId ||
            (mode.type === "retained_startup" &&
              (current.runId !== mode.runId || now - mode.receivedAt >= STARTUP_TTL_SECONDS)) ||
            (startup?.registeredRunId != null && current.runId !== startup.registeredRunId)
          ) {
            if (mode.type === "retained_startup") return { reply: { status: 204 } as const };
            join = { type: "unjoined" };
          }
        }
        return { work: { delivery, harness, selection, join, readChecks, cue } };
      }).pipe(
        Effect.asSome,
        Effect.raceFirst(
          Effect.sleep(Duration.millis(workLeft)).pipe(
            Effect.andThen(Effect.suspend(() => Effect.sleep(Duration.millis(extraMs)))),
            Effect.as(Option.none()),
          ),
        ),
      );
      if (Option.isNone(prepared)) {
        handoff.timedOut = true;
        yield* unserved("over_budget", {
          ...known,
          reason: encodeJson({
            phase,
            active_ms: Math.round(
              Number(phaseClock.monotonicTimeNanosUnsafe() - phaseStarted) / 1_000_000,
            ),
            completed_ms: Object.fromEntries(
              Object.entries(completed).map(([name, ms]) => [name, Math.round(ms)]),
            ),
          }),
        });
        return { status: 204 } as const;
      }
      if ("reply" in prepared.value) {
        if (
          startup !== undefined &&
          request.delivery !== undefined &&
          !("retainStartup" in prepared.value && prepared.value.retainStartup)
        )
          startups.delete(request.delivery);
        if (
          stage1 &&
          startup &&
          "retainStartup" in prepared.value &&
          prepared.value.retainStartup
        ) {
          const { resolve } = startup.write;
          handoff.cont = { run: () => resolve(null), cancel: (reason) => resolve(reason) };
          return { ...prepared.value.reply, afterReply: handoff.cont };
        }
        return prepared.value.reply;
      }
      const { delivery, harness, selection, join, readChecks, cue } = prepared.value.work;
      const now = yield* nowSeconds;
      const reply = state.decide({
        harness,
        delivery,
        ...(request.pointerDelivery === undefined
          ? {}
          : { pointerDelivery: request.pointerDelivery }),
        selection,
        join,
        readChecks,
        readOwner: owner,
        ...(historical ? { historical } : {}),
        cue,
        now,
        startedAt: receivedAt,
        deliveryMode: mode.type === "late_result" ? "hook" : mode.type,
      });
      startups.delete(delivery);
      if (reply.momentId !== undefined) {
        handoff.attach?.(reply.momentId);
        if (
          stage1 &&
          selection.moment.kind === "session_start" &&
          selection.moment.source === "clear"
        ) {
          stage1.clear(harness, selection.moment.session, receivedAt);
        }
      }
      if (reply.momentId !== undefined && handoff.cont)
        return Object.defineProperty(reply, "afterReply", { value: handoff.cont });
      return reply;
    },
    NodeSqliteClient.readOnly,
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD moment failed", { cause }).pipe(
        Effect.as({ status: 204 } as const),
      ),
    ),
    Effect.scoped,
  );

  const serveMoment = (request: MomentRequest, mode?: Parameters<typeof workMoment>[2]) =>
    Effect.suspend(() => {
      const handoff: Handoff = {};
      return workMoment(handoff, request, mode).pipe(
        Effect.onExit((exit) =>
          Effect.sync(() => {
            if (handoff.captureMs !== undefined) stage1?.registration(handoff.captureMs);
            if (handoff.cont && (!Exit.isSuccess(exit) || exit.value.afterReply !== handoff.cont))
              handoff.cont.cancel(handoff.timedOut ? "pre_return_timeout" : "pre_return_error");
          }),
        ),
      );
    });

  /**
   * Serve the held agy results of `session` (every session, from the sweep) once their exit is
   * projected or `LATE_EXIT_SECONDS` have passed. A replay runs in the service scope, so a hook cut
   * by its budget while waiting for it does not cut the replay. Its reply was sent long ago, so the
   * replay itself starts the deferred Stage 1 work, once, before it settles.
   */
  const settleLate = Effect.fnUntraced(function* (session?: string) {
    const now = yield* nowSeconds;
    for (const [delivery, late] of lateResults) {
      if (session !== undefined && late.session !== session) continue;
      if (
        late.replay === undefined &&
        now - late.receivedAt < LATE_EXIT_SECONDS &&
        (yield* projectedExit(late.join, late.turn, late.call)) === "pending"
      )
        continue;
      late.replay ??= yield* serveMoment(late.request, {
        type: "late_result",
        receivedAt: late.receivedAt,
      }).pipe(
        Effect.tap((reply) => Effect.sync(() => reply.afterReply?.run())),
        Effect.ensuring(Effect.sync(() => lateResults.delete(delivery))),
        Effect.forkIn(serviceScope),
      );
      yield* Fiber.await(late.replay);
    }
  });

  const recoverStartups: ContextmdServing["Service"]["nativeSessionRegistered"] = Effect.fn(
    "ContextmdServing.recoverStartups",
  )(
    function* (input) {
      yield* pruneStartups(yield* nowSeconds);
      if (startups.size === 0) return;
      const join = yield* resolveRun(input.nativeSessionId);
      if (join.type !== "run" || join.runId !== input.runId) return;
      const pending = [...startups.entries()].filter(
        ([, entry]) =>
          entry.session === input.nativeSessionId &&
          (entry.registeredRunId === null || entry.registeredRunId === input.runId),
      );
      for (const [, entry] of pending) {
        entry.registeredRunId = input.runId;
      }
      for (const [delivery, entry] of pending) {
        // Let the original hook finish before recovering its retained payload.
        yield* Deferred.await(entry.finished);
        if (startups.get(delivery) !== entry || entry.phase === "recovering") continue;
        entry.phase = "recovering";
        const recovered = yield* serveMoment(entry.request, {
          type: "retained_startup",
          runId: input.runId,
          receivedAt: entry.receivedAt,
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              entry.phase = "waiting";
            }),
          ),
        );
        // Recovery can race the original socket's finish or close, in either order.
        const cont = recovered.afterReply;
        if (cont)
          void entry.write.promise.then((reason) =>
            reason ? cont.cancel(reason) : setImmediate(cont.run),
          );
      }
    },
    NodeSqliteClient.readOnly,
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD startup registration failed", { cause }),
    ),
  );

  const nativeSessionRegistered: ContextmdServing["Service"]["nativeSessionRegistered"] = Effect.fn(
    "ContextmdServing.nativeSessionRegistered",
  )(function* (input) {
    stage1?.hooks.start(input);
    if (![...startups.values()].some((entry) => entry.session === input.nativeSessionId)) return;
    if (recovering.get(input.nativeSessionId)?.runId === input.runId) return;
    const recovery = { runId: input.runId, ready: yield* Deferred.make<void>() };
    // Publish the barrier synchronously, before dispatch can produce another hook.
    recovering.set(input.nativeSessionId, recovery);
    yield* recoverStartups(input).pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          if (recovering.get(input.nativeSessionId) === recovery)
            recovering.delete(input.nativeSessionId);
          yield* Deferred.succeed(recovery.ready, undefined);
        }),
      ),
      Effect.forkIn(serviceScope),
    );
  });

  const settle: ContextmdServing["Service"]["settle"] = Effect.fn("ContextmdServing.settle")(
    function* (delivery) {
      const now = yield* nowSeconds;
      return state.settle(delivery, now) ? ({ status: 204 } as const) : ({ status: 404 } as const);
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("ContextMD settle failed", { cause }).pipe(
        Effect.as({ status: 404 } as const),
      ),
    ),
  );

  const release: ContextmdServing["Service"]["release"] = (delivery) =>
    Effect.sync(() =>
      state.releaseReservation(delivery, clock.currentTimeMillisUnsafe() / 1000)
        ? ({ status: 204 } as const)
        : ({ status: 404 } as const),
    ).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("ContextMD release failed", { cause }).pipe(
          Effect.as({ status: 404 } as const),
        ),
      ),
    );

  const rejected: ContextmdServing["Service"]["rejected"] = (request) =>
    nowSeconds.pipe(
      Effect.map((now) =>
        state.logUnserved({
          harness: request.harness ?? null,
          delivery: request.delivery ?? null,
          status: "unauthorized",
          now,
          startedAt: now,
        }),
      ),
      Effect.ignoreCause,
    );

  const pointerTransition = (delivery: string, transition: (now: number) => boolean) =>
    nowSeconds.pipe(
      Effect.map((now) => (transition(now) ? { status: 204 as const } : { status: 409 as const })),
      Effect.catchCause((cause) =>
        Effect.logWarning("ContextMD pointer transition failed", { delivery, cause }).pipe(
          Effect.andThen(Effect.fail(new PointerDeliveryError({ delivery, cause }))),
        ),
      ),
    );
  return ContextmdServing.of({
    stage1,
    moment: Effect.fn("ContextmdServing.moment")((request) => serveMoment(request)),
    nativeSessionRegistered,
    settle,
    release,
    rejected,
    checkShown,
    pointerApplying: Effect.fn("ContextmdServing.pointerApplying")((delivery) =>
      pointerTransition(delivery, (now) => state.markPointerApplying(delivery, now)),
    ),
    pointerSettle: Effect.fn("ContextmdServing.pointerSettle")((delivery) =>
      pointerTransition(delivery, (now) => state.settlePointer(delivery, now)),
    ),
    pointerRelease: Effect.fn("ContextmdServing.pointerRelease")((delivery, reason) =>
      pointerTransition(delivery, () => state.releasePointer(delivery, reason)),
    ),
    currentInstructions,
    stageSessionInstructions,
    recordInstallations,
    attachSessionInstructions,
    releaseSessionInstructions,
    recordNativeFork,
  });
});

export const layer = Layer.effect(ContextmdServing, make);
