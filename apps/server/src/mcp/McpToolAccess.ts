import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2LinkOrigin } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as McpRouting from "./McpRouting.ts";
import { checkOutsideGrant } from "./outsideGrant.ts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Semaphore from "effect/Semaphore";
import * as Struct from "effect/Struct";
import type * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as McpSchema from "effect/ai/McpSchema";
import type * as Tool from "effect/ai/Tool";
import type * as Toolkit from "effect/ai/Toolkit";
import {
  DispatchModeLimit,
  type DispatchModeRefusal,
} from "../orchestration-v2/DispatchModeLimit.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ToolFailures from "./ToolFailures.ts";
import {
  assertFullAccessNamingLink,
  assertNotLinked,
  assertSameLink,
  callerLinkOrigin,
} from "./linkOrigin.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import { resolveInteractionMode, resolveRuntimeMode } from "./delegatedTaskModes.ts";
import {
  assertBroadestAccess,
  assertLiveCaller,
  assertTargetWithinLimits,
  type Caller,
  loadCaller,
  readCaller,
  unavailable,
} from "./threadAccess.ts";
import {
  registerToolEffect,
  classifyToolEffect,
  type McpToolEffectClassification,
} from "./McpToolEffects.ts";

/** Private constructors only enforce types; the token also blocks runtime construction. */
const builtHere: unique symbol = Symbol("t3/mcp/McpToolAccess/builtHere");

const refuseOutsideConstruction = (token: symbol) => {
  if (token !== builtHere) {
    throw new TypeError("Only McpToolAccess builds MCP tool declarations and handler layers.");
  }
};

let declare: <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  effect?: McpToolEffectClassification,
  threadBound?: boolean,
  /** Fork: runs before routing picks an environment or a destination thread. */
  beforeRouting?: (params: P) => Effect.Effect<void, OrchestratorMcpFailure, R>,
) => Declaration<(params: P) => Effect.Effect<A, E | OrchestratorMcpFailure, R>>;

type CheckedHandlerOf<D> = D extends Declaration<infer Handler> ? Handler : never;

interface CheckedHandler extends Struct.Lambda {
  <Handler>(declaration: Declaration<Handler>): Handler;
  readonly "~lambda.out": CheckedHandlerOf<this["~lambda.in"]>;
}
let checkedHandler: CheckedHandler;

let handlersLayer: <Tools extends Record<string, Tool.Any>, EX, RX>(
  layer: Layer.Layer<Tool.HandlersFor<Tools>, EX, RX>,
) => HandlersLayer<Tools, EX, RX>;

/** t3code/no-raw-mcp-registration confines Effect's unchecked registration API to McpHttpServer. */
export class Declaration<out Handler> {
  readonly #handle: Handler;
  readonly effect: McpToolEffectClassification;
  /** Needs a calling T3 thread, so outside clients must not be offered the tool. */
  readonly threadBound: boolean;
  private constructor(
    token: typeof builtHere,
    handle: Handler,
    effect: McpToolEffectClassification,
    threadBound: boolean,
  ) {
    refuseOutsideConstruction(token);
    this.#handle = handle;
    this.effect = effect;
    this.threadBound = threadBound;
  }
  static {
    declare = (handle, effect = "owned", threadBound = false, beforeRouting) =>
      new Declaration(
        builtHere,
        (params) =>
          McpRouting.CurrentTool.pipe(
            Effect.flatMap((tool) => checkOutsideGrant(tool?.name ?? "", params)),
            Effect.andThen(beforeRouting?.(params) ?? Effect.void),
            Effect.andThen(McpRouting.withContext(params, handle(params))),
          ),
        effect,
        threadBound,
      );
    checkedHandler = Struct.lambda<CheckedHandler>((declaration) => declaration.#handle);
  }
}

export const either = <P, A, E, R, A2, E2, R2>(
  useFirst: (params: P) => boolean,
  first: Declaration<(params: P) => Effect.Effect<A, E, R>>,
  second: Declaration<(params: P) => Effect.Effect<A2, E2, R2>>,
  effect: McpToolEffectClassification = "owned",
) =>
  declare(
    (params: P): Effect.Effect<A | A2, E | E2, R | R2> =>
      useFirst(params) ? checkedHandler(first)(params) : checkedHandler(second)(params),
    effect,
    first.threadBound && second.threadBound,
  );

const refuseReadOnlyClient = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) =>
    scope.client?.access === "read-only"
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message:
              "This tool changes the environment, and this MCP client was approved for read-only access.",
          }),
        )
      : Effect.void,
  ),
);

/**
 * An agent can start a turn on its own and call a tool before the run that shows the turn is
 * active, so wait for that run. It needs the thread's lock to start: never wait under one.
 */
const liveCaller = Effect.fn("McpToolAccess.liveCaller")(function* <E, R>(
  load: Effect.Effect<Caller, E, R>,
) {
  const wakes = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const { thread } = yield* McpInvocationContext.McpInvocationContext;
  const loadActive = Effect.gen(function* () {
    while (true) {
      // Taken before the read, so a run that starts during it is not missed.
      const nextRun = thread === undefined ? undefined : wakes.settled?.(thread.threadId);
      const current = yield* load;
      if (nextRun === undefined || current.caller?.activeRunId !== null) return current;
      yield* nextRun;
    }
  });
  const current = yield* loadActive.pipe(
    Effect.timeoutOption("60 seconds"),
    Effect.flatMap(Option.match({ onNone: () => load, onSome: Effect.succeed })),
  );
  yield* assertLiveCaller(current);
  return current;
});

const writingCaller = refuseReadOnlyClient.pipe(Effect.andThen(liveCaller(loadCaller())));

const orchestratingCaller = refuseReadOnlyClient.pipe(Effect.andThen(liveCaller(readCaller())));

const requireThreadCaller = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) => McpInvocationContext.requireThreadScope(scope, "This tool")),
);

export const reads = <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  forwarded?: McpRouting.Forwarded<A, P>,
) => declare((params: P) => McpRouting.invoke(params, handle, forwarded), "read");

// Peer agents have no destination thread; opt-in keeps other caller reads from widening.
export const readsAsCaller = <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  options?: {
    readonly linkedCallers?: "allowed";
    readonly effect?: McpToolEffectClassification;
  },
) =>
  declare(
    (params: P) =>
      McpInvocationContext.McpInvocationContext.pipe(
        Effect.flatMap((scope) =>
          options?.linkedCallers === "allowed" && scope.client?.linked === true
            ? scope.client.access === "read-only"
              ? Effect.fail(
                  new OrchestratorMcpFailure({
                    code: "capability_denied",
                    message: "This read requires a peer link with agent access.",
                  }),
                )
              : Effect.void
            : requireThreadCaller,
        ),
        Effect.flatMap(() => McpRouting.invoke(params, handle)),
      ),
    options?.effect ?? "read",
    options?.linkedCallers !== "allowed",
  );

// Each of these reads holds one of the server's four SQLite readers for seconds on a large
// database. A burst of agents reading history took every reader, and UI reads waited behind them.
const historyReads = Semaphore.makeUnsafe(2);

/** A read over many threads or a whole timeline. Only two run at once; the rest wait their turn. */
export const readsHistory = <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  forwarded?: McpRouting.Forwarded<A, P>,
) => reads((params: P) => historyReads.withPermits(1)(handle(params)), forwarded);

/**
 * Acts as the calling T3 thread (its subagents, preview tabs, devices,
 * worktree) while that thread's run is live. Only an agent running inside a
 * T3 thread has one.
 */
export const actsAsCaller = <P, A, E, R>(
  handle: (params: P, activeRunId: RunId | null) => Effect.Effect<A, E, R>,
  effect: "read" | "owned" | "external-unknown" = "owned",
) =>
  declare(
    (params: P) =>
      requireThreadCaller.pipe(
        Effect.andThen(writingCaller),
        Effect.flatMap(({ caller }) =>
          McpRouting.invoke(params, (local) => handle(local, caller?.activeRunId ?? null)),
        ),
      ),
    effect,
    true,
  );

export const checkPreviewAccess = Effect.fn("McpToolAccess.checkPreviewAccess")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  threadId: ThreadId,
) {
  const denied = () =>
    new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "The original invocation no longer has preview access.",
    });
  const settings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const threads = yield* Effect.serviceOption(Threads.ThreadManagementService);
  if (!scope.capabilities.has("preview") || Option.isNone(settings) || Option.isNone(threads))
    return yield* denied();
  const thread = yield* threads.value.getThreadShell(threadId).pipe(Effect.mapError(denied));
  if (thread === null || thread.archivedAt !== null || thread.deletedAt !== null)
    return yield* denied();
  const current = yield* settings.value.getSettings.pipe(Effect.mapError(denied));
  if (!resolveProjectSettings(current, thread.projectId).settings.enableAgentBrowserAccess)
    return yield* denied();
});

/** A destination context selected at ingress need not be running a provider. */
export const recheckResource = Effect.fn("McpToolAccess.recheckResource")(function* (
  intent: "device" | "preview" | "thread-resource",
) {
  const scope = yield* requireThreadCaller;
  yield* refuseReadOnlyClient;
  if (scope.client?.linked === true && scope.peer !== undefined) {
    if (intent !== "thread-resource" && !scope.capabilities.has(intent))
      return yield* unavailable();
    yield* recheckResourceContext;
    return scope;
  }
  yield* writingCaller;
  return scope;
});

export const actsOnResource = <P, A, E, R>(
  intent: Parameters<typeof recheckResource>[0],
  handle: (params: P) => Effect.Effect<A, E, R>,
  effect: "read" | "owned" | "external-unknown" = "owned",
) =>
  declare(
    (params: P) => recheckResource(intent).pipe(Effect.andThen(McpRouting.invoke(params, handle))),
    effect,
    true,
  );

/** Remote resources can belong to an idle destination thread. */
export const recheckResourceContext = Effect.gen(function* () {
  const caller = yield* loadCaller();
  const { scope } = caller;
  if (scope.client?.linked === true && scope.peer !== undefined && scope.thread !== undefined) {
    if (caller.caller?.archivedAt !== null)
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "The resource context is no longer available.",
      });
    yield* assertSameLink({ scope, caller: undefined }, caller.caller);
  } else {
    yield* assertLiveCaller(caller);
  }
});

/** Staging is generic attachment work; its eventual native consumer owns resource capability consent. */
export const stagesAttachments = <P, A, E, R>(handle: (params: P) => Effect.Effect<A, E, R>) =>
  declare((params: P) =>
    refuseReadOnlyClient.pipe(
      Effect.andThen(readCaller()),
      Effect.andThen(recheckResourceContext),
      Effect.andThen(McpRouting.invoke(params, handle)),
    ),
  );

/**
 * Changes something that belongs to no thread, such as a pending upload or a
 * scheduled task. Work a linked environment started may not: none of it
 * carries the link's origin, so none of it is that link's.
 */
export const writes = <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  options?: {
    /** Whether a linked caller may make it, as for uploads its own sends need. */
    readonly linkedCallers?: "allowed" | { readonly refused: string };
  },
) =>
  declare((params: P) =>
    orchestratingCaller.pipe(
      Effect.tap((caller) =>
        options?.linkedCallers === "allowed"
          ? Effect.void
          : assertNotLinked(
              caller,
              options?.linkedCallers?.refused ?? "change this environment's scheduled tasks",
            ),
      ),
      Effect.flatMap(() => McpRouting.invoke(params, handle)),
    ),
  );

/**
 * Drives work that runs for this environment's owner in modes its definition picks, such as a
 * workflow run. `what` names it in a refusal, after "can" or "cannot".
 */
export const writesOwnerWork = <P, A, E, R>(
  what: string,
  handle: (params: P) => Effect.Effect<A, E, R>,
) =>
  declare((params: P) =>
    orchestratingCaller.pipe(
      Effect.tap((caller) => assertNotLinked(caller, what)),
      Effect.tap((caller) => assertBroadestAccess(caller, what)),
      Effect.flatMap(() => McpRouting.invoke(params, handle)),
    ),
  );

/**
 * Unlike `writes` it does not need thread control; the handler checks its
 * capability, as the capability toolkits do.
 */
export const writesWithCapability = <P, A, E, R>(
  handle: (params: P) => Effect.Effect<A, E, R>,
  effect: "owned" | "external-unknown" = "owned",
  options?: { readonly linkedCallers?: "allowed" },
) =>
  declare(
    (params: P) =>
      writingCaller.pipe(
        Effect.tap((caller) =>
          options?.linkedCallers === "allowed"
            ? Effect.void
            : assertNotLinked(caller, "start work here that is not its link's"),
        ),
        Effect.flatMap(() => McpRouting.invoke(params, handle)),
      ),
    effect,
  );

export const writesThreads = <P, A, E, R>(
  threads: (
    params: P,
    scope: McpInvocationContext.McpInvocationScope,
  ) => ReadonlyArray<ThreadId | undefined>,
  handle: (params: P) => Effect.Effect<A, E, R>,
  /** Fork: refuses calls that work only here, before routing. */
  beforeRouting?: (params: P) => Effect.Effect<void, OrchestratorMcpFailure, R>,
  forwarded?: McpRouting.Forwarded<A, P>,
) =>
  declare(
    (params: P) =>
      Effect.gen(function* () {
        const caller = yield* writingCaller;
        for (const threadId of McpRouting.isRemote(params, caller.scope)
          ? []
          : threads(params, caller.scope)) {
          if (threadId === undefined) continue;
          const target = yield* caller.threads
            .getThreadShell(threadId)
            .pipe(Effect.mapError(() => ToolFailures.atStage(unavailable(), "target")));
          if (target !== null && target.deletedAt === null) {
            yield* assertTargetWithinLimits(caller.limits, target, caller.scope.client);
            yield* assertSameLink(caller, target);
          }
        }
        // Modes can rise after this check; the orchestrator rechecks under lock and records refusal before handlers wrap errors.
        const refused = yield* Ref.make<DispatchModeRefusal | undefined>(undefined);
        return yield* McpRouting.invoke(params, handle, forwarded).pipe(
          Effect.provideService(DispatchModeLimit, { ...caller.limits, refused }),
          Effect.catch((error) =>
            Effect.flatMap(Ref.get(refused), (refusal) =>
              Effect.fail<E | OrchestratorMcpFailure>(
                refusal === undefined ? error : escalationDenied(refusal),
              ),
            ),
          ),
        );
      }),
    undefined,
    undefined,
    beforeRouting,
  );

/** Fork: another environment, a linked caller or a selected destination thread is refused. */
export const refuseElsewhere =
  (elsewhere: string) => (params: { readonly contextThreadId?: ThreadId | undefined }) =>
    McpInvocationContext.McpInvocationContext.pipe(
      Effect.flatMap((scope) =>
        scope.client?.linked === true ||
        McpRouting.isRemote(params, scope) ||
        (params.contextThreadId !== undefined && params.contextThreadId !== scope.thread?.threadId)
          ? Effect.fail(
              new OrchestratorMcpFailure({ code: "capability_denied", message: elsewhere }),
            )
          : Effect.void,
      ),
    );

/**
 * Fork: a write by an agent in a thread here, on threads here (toolboxmd/chromeria#1601). Another
 * environment, a linked caller and a selected destination thread are refused before routing.
 */
export const writesThreadsHereAsCaller = <
  P extends { readonly contextThreadId?: ThreadId | undefined },
  A,
  E,
  R,
>(
  elsewhere: string,
  handle: (params: P) => Effect.Effect<A, E, R>,
) => {
  const write = checkedHandler(writesThreads(() => [], handle));
  return declare(
    (params: P) => requireThreadCaller.pipe(Effect.andThen(write(params))),
    "owned",
    true,
    refuseElsewhere(elsewhere),
  );
};

const escalationDenied = (refusal: DispatchModeRefusal) =>
  new OrchestratorMcpFailure({
    code:
      refusal.mode === "runtime"
        ? "runtime_mode_escalation_denied"
        : "interaction_mode_escalation_denied",
    message: `Thread ${refusal.threadId} now runs in ${refusal.runtimeMode}/${refusal.interactionMode} mode, above this caller's. Its user changed it while this call ran.`,
  });

export interface StartedModes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  /** The linked environment the caller acts for. The thread must carry it. */
  readonly linkOrigin: OrchestrationV2LinkOrigin | undefined;
}

export const startsThreads = <P, A, E, R, E2 = never, R2 = never>(
  modes: (params: P) => {
    readonly runtimeMode?: RuntimeMode | undefined;
    readonly interactionMode?: ProviderInteractionMode | undefined;
  },
  handle: (params: P, modes: StartedModes) => Effect.Effect<A, E, R>,
  linked: "stamped" | { readonly refused: string },
  forwarded?: McpRouting.Forwarded<A, P, E2, R2>,
) =>
  declare((params: P) =>
    Effect.gen(function* () {
      const caller = yield* writingCaller;
      const { limits } = caller;
      if (linked !== "stamped") yield* assertNotLinked(caller, linked.refused);
      const requested = modes(params);
      const started: StartedModes = {
        runtimeMode: yield* resolveRuntimeMode(limits.runtimeMode, requested.runtimeMode),
        interactionMode: yield* resolveInteractionMode(
          limits.interactionMode,
          requested.interactionMode,
        ),
        linkOrigin: callerLinkOrigin(caller),
      };
      return yield* McpRouting.invoke(params, (local) => handle(local, started), forwarded);
    }),
  );

const fullAccessRequired =
  "Changing projects or environment settings needs a live full-access/default calling thread or a full-access client.";
const changesEnvironment = "change projects or environment settings";

/** Recheck after waits before writing; caller modes may have changed. */
export const writesEnvironment = <P, A, E, R>(
  handle: (
    params: P,
    check: Effect.Effect<Caller, OrchestratorMcpFailure, CheckServices>,
  ) => Effect.Effect<A, E, R>,
  effect: "owned" | "external-unknown" = "owned",
) => {
  const allow = Effect.fn("McpToolAccess.allowEnvironmentWrite")(function* (caller: Caller) {
    const tool = yield* McpRouting.CurrentTool;
    if (tool?.name === "t3_environment_link" || tool?.name === "t3_environment_unlink") {
      const origin = callerLinkOrigin(caller);
      if (origin !== undefined && (origin.adopted !== true || caller.scope.client?.linked === true))
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: `This work came from ${origin.label}. Only a local caller can change this environment's links.`,
        });
    }
    yield* assertFullAccessNamingLink(caller, fullAccessRequired, changesEnvironment);
    yield* assertNotLinked(caller, changesEnvironment);
  });
  // Handlers check again under a thread lock, where nothing may wait for a wake's run.
  const recheck = readCaller().pipe(Effect.tap(assertLiveCaller), Effect.tap(allow));
  return declare(
    (params: P) =>
      orchestratingCaller.pipe(
        Effect.tap(allow),
        Effect.flatMap(() => McpRouting.invoke(params, (local) => handle(local, recheck))),
      ),
    effect,
  );
};

type CheckServices = Effect.Services<typeof orchestratingCaller>;

type Declarations<Handlers> = {
  readonly [Name in keyof Handlers]: Declaration<Handlers[Name]> & NotCallable;
};

type NotCallable = { readonly call?: never } & { readonly apply?: never };

export type Handlers<Tools extends Record<string, Tool.Any>> = Declarations<
  Toolkit.HandlersFrom<Tools>
>;

export class HandlersLayer<Tools extends Record<string, Tool.Any>, EX = never, RX = never> {
  readonly #layer: Layer.Layer<Tool.HandlersFor<Tools>, EX, RX>;
  private constructor(
    token: typeof builtHere,
    layer: Layer.Layer<Tool.HandlersFor<Tools>, EX, RX>,
  ) {
    refuseOutsideConstruction(token);
    this.#layer = layer;
  }
  static {
    handlersLayer = (layer) => new HandlersLayer(builtHere, layer);
  }
  static layer<Tools extends Record<string, Tool.Any>, EX, RX>(
    handlers: HandlersLayer<Tools, EX, RX>,
  ) {
    return handlers.#layer;
  }
}

const checkedHandlers = <Handlers>(declarations: Declarations<Handlers>): Handlers =>
  Struct.map(declarations, checkedHandler);

const routedHandlers = <Tools extends Record<string, Tool.Any>>(
  toolkit: Toolkit.Toolkit<Tools>,
  declarations: Handlers<Tools>,
): Toolkit.HandlersFrom<Tools> => {
  const handlers: {
    -readonly [K in keyof Toolkit.HandlersFrom<Tools>]: Toolkit.HandlersFrom<Tools>[K];
  } = {
    ...checkedHandlers<Toolkit.HandlersFrom<Tools>>(declarations),
  };
  for (const name of Object.keys(handlers) as Array<keyof Toolkit.HandlersFrom<Tools>>) {
    const tool = toolkit.tools[name as keyof Tools];
    if (tool === undefined) throw new Error(`Missing registered tool ${String(name)}.`);
    registerToolEffect(tool, declarations[name].effect);
    const handler = handlers[name];
    handlers[name] = (params, context) =>
      handler(params, context).pipe(
        Effect.provideService(McpRouting.CurrentTool, toolkit.tools[name as keyof Tools]),
        Effect.provideService(
          McpRouting.CurrentEffect,
          classifyToolEffect(declarations[name].effect, params),
        ),
        // The MCP result of a declared failure is its message, so its code is noted here for analytics.
        Effect.tapError(
          Effect.fnUntraced(function* (error) {
            const failure = yield* ToolFailures.ToolCallFailure;
            const code = ToolFailures.declaredFailureCode(error);
            if (failure === undefined || code === undefined) return;
            failure.code = code;
            if (
              code === "orchestration_error" &&
              (name === "t3_thread_read" || name === "t3_thread_send" || name === "html_preview")
            ) {
              failure.stage = ToolFailures.orchestrationStage(error);
            }
          }),
        ),
      );
  }
  // The nominal declarations were checked against this toolkit before mapping.
  // TypeScript cannot reduce the remapped conditional keys after removing readonly.
  return handlers as unknown as Toolkit.HandlersFrom<Tools>;
};

const THREAD_ONLY = new Set<unknown>([
  McpInvocationContext.hiddenFromOutsideClients,
  McpInvocationContext.hiddenWithoutBackgroundWait,
  McpInvocationContext.captainsOnly,
]);

/** A tool that needs a calling thread must be hidden from outside clients at discovery. */
const requireHiddenFromOutsideClients = <Tools extends Record<string, Tool.Any>>(
  toolkit: Toolkit.Toolkit<Tools>,
  declarations: Handlers<Tools>,
) =>
  Effect.forEach(
    Object.entries<Declaration<unknown>>(declarations),
    ([name, declaration]) => {
      const tool = toolkit.tools[name];
      return declaration.threadBound &&
        tool !== undefined &&
        !THREAD_ONLY.has(Context.getOrUndefined(tool.annotations, McpSchema.EnabledWhen))
        ? Effect.die(
            `${name} acts as its calling thread, so outside clients must not be offered it.`,
          )
        : Effect.void;
    },
    { discard: true },
  );

/** `Toolkit.toLayer` for handlers that all declare their access. */
export const toLayer = <Tools extends Record<string, Tool.Any>, EX = never, RX = never>(
  toolkit: Toolkit.Toolkit<Tools>,
  build: Handlers<Tools> | Effect.Effect<Handlers<Tools>, EX, RX>,
): HandlersLayer<Tools, EX, Exclude<RX, Scope.Scope>> =>
  handlersLayer(
    toolkit.toLayer(
      Effect.isEffect(build)
        ? Effect.flatMap(build, (declarations) =>
            requireHiddenFromOutsideClients(toolkit, declarations).pipe(
              Effect.as(routedHandlers(toolkit, declarations)),
            ),
          )
        : requireHiddenFromOutsideClients(toolkit, build).pipe(
            Effect.as(routedHandlers(toolkit, build)),
          ),
    ),
  );
