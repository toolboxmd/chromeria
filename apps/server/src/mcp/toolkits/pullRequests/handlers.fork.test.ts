import { EnvironmentId, CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationProjectShell } from "@t3tools/contracts/orchestrationProject";
import type {
  OrchestrationV2ServerCommand as OrchestrationCommand,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { PullRequestOperationError, type PullRequestRef } from "@t3tools/contracts/pullRequest";
import type { PullRequestReviewGuideResult } from "@t3tools/contracts/pullRequestReviewGuide";
import { SourceControlProviderKind } from "@t3tools/contracts/sourceControl";
import type { ThreadPullRequestLink } from "@t3tools/contracts/threadPullRequest";
import { describe, expect, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import type * as Tool from "effect/ai/Tool";

import * as GitManager from "../../../git/GitManager.ts";
import * as ProviderReplayHarness from "../../../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import {
  type PullRequestTestThread,
  v2PullRequestThread,
} from "../../../../testkit/PullRequestFixtures.ts";
import * as ProjectService from "../../../project/ProjectService.ts";
import * as PullRequestSyncReactor from "../../../orchestration-v2/PullRequestSyncReactor.ts";
import * as AgentPullRequestEnds from "../../../orchestration-v2/AgentPullRequestEnds.ts";
import * as PullRequestWatchService from "../../../pullRequest/PullRequestWatchService.ts";
import * as PullRequestReviewGuideService from "../../../pullRequest/PullRequestReviewGuideService.ts";
import * as PullRequestService from "../../../pullRequest/PullRequestService.ts";
import * as ServerConfig from "../../../config.ts";
import * as ServerSettings from "../../../serverSettings.ts";
import * as WorkspaceFolders from "../../../workspace/WorkspaceFolders.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import { threadPullRequestKeysEqual } from "../../../sourceControl/threadPullRequests.ts";
import * as Sqlite from "../../../persistence/Sqlite.ts";
import {
  CurrentRequest,
  layer as receiptLayer,
  McpRequestReceipts,
} from "../../McpRequestReceipts.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import * as PullRequestsHandlers from "./handlers.ts";
import { PullRequestsToolkit } from "./tools.ts";

const PROJECT_ID = ProjectId.make("project-1");
const THREAD_ID = ThreadId.make("thread-1");

const testCrypto = SecureRandom.make((size) => new Uint8Array(size).fill(7));

const invocation = (
  capabilities: ReadonlyArray<McpInvocationContext.McpCapability>,
): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("environment-1"),
  requestNamespace: "provider-session-1",
  thread: {
    threadId: THREAD_ID,
    providerSessionId: "provider-session-1",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(capabilities),
  issuedAt: 1,
});

function makeProject(
  repositoryIdentity: OrchestrationProjectShell["repositoryIdentity"] = {
    canonicalKey: "github.com/t3tools/t3code",
    locator: {
      source: "git-remote",
      remoteName: "origin",
      remoteUrl: "git@github.com:T3Tools/T3Code.git",
    },
    provider: SourceControlProviderKind.make("github"),
    displayName: "T3Tools/T3Code",
    owner: "T3Tools",
    name: "T3Code",
  },
): OrchestrationProjectShell {
  return {
    id: PROJECT_ID,
    title: "Project",
    workspaceRoot: "/workspace/project",
    defaultModelSelection: null,
    scripts: [],
    repositoryIdentity,
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: "2026-08-01T00:00:00.000Z",
  };
}

function makeThread(pullRequests: ReadonlyArray<ThreadPullRequestLink>): PullRequestTestThread {
  return {
    id: THREAD_ID,
    projectId: PROJECT_ID,
    title: "Thread",
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    pullRequests,
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: "2026-08-20T00:00:00.000Z",
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    latestUserMessageAt: "2026-08-20T00:00:00.000Z",
  };
}

function makeLink(
  number: number,
  overrides: Partial<ThreadPullRequestLink> & {
    readonly headBranch?: string;
    readonly baseBranch?: string;
  } = {},
): ThreadPullRequestLink {
  const { headBranch, baseBranch, ...rest } = overrides;
  return {
    host: "github.com",
    repository: "t3tools/t3code",
    number,
    url: `https://github.com/t3tools/t3code/pull/${number}`,
    source: "manual",
    linkedAt: "2026-08-10T00:00:00.000Z",
    snapshot:
      headBranch === undefined
        ? null
        : {
            state: "open",
            title: `PR ${number}`,
            headBranch,
            baseBranch: baseBranch ?? "main",
            isDraft: false,
            updatedAt: null,
            syncedAt: "2026-08-27T00:00:00.000Z",
          },
    stack: null,
    ...rest,
  };
}

interface HarnessOptions {
  readonly receipts?: McpRequestReceipts["Service"];
  readonly thread?: PullRequestTestThread | null;
  readonly engine?: Orchestrator.OrchestratorV2Shape;
  readonly removedUrl?: string;
  readonly purposeSelection?: OrchestrationV2ThreadShell["purposeSelection"];
  readonly purposeDeliveries?: OrchestrationV2ThreadShell["purposeDeliveries"];
  readonly project?: OrchestrationProjectShell | null;
  readonly reject?: (command: OrchestrationCommand) => string | null;
  readonly projects?: ReadonlyArray<OrchestrationProjectShell>;
  readonly generate?: (
    input: PullRequestRef,
  ) => Effect.Effect<
    PullRequestReviewGuideResult & { started: boolean },
    PullRequestOperationError
  >;
  readonly pullRequests?: Partial<PullRequestService.PullRequestService["Service"]>;
  readonly git?: Partial<GitManager.GitManager["Service"]>;
  readonly managedPolicy?: Parameters<typeof ServerSettings.layerTest>[1];
}

const NO_GUIDE: PullRequestReviewGuideResult = { guide: null, run: null, currentHeadSha: "head-1" };

const makeHarness = Effect.fn("makePullRequestsToolkitHarness")(function* (
  options: HarnessOptions = {},
) {
  const commands = yield* Ref.make<ReadonlyArray<OrchestrationCommand>>([]);
  const guideRequests = yield* Ref.make<ReadonlyArray<PullRequestRef>>([]);
  let thread = options.thread === undefined ? makeThread([]) : options.thread;
  const project = options.project === undefined ? makeProject() : options.project;
  const dispatch: Orchestrator.OrchestratorV2Shape["dispatch"] = (command) =>
    Effect.gen(function* () {
      const rejection = options.reject?.(command) ?? null;
      if (rejection !== null)
        return yield* new Orchestrator.OrchestratorDispatchError({
          commandId: command.commandId,
          commandType: command.type,
          cause: rejection,
        });
      if (options.engine) {
        const result = yield* options.engine.dispatch(command);
        yield* Ref.update(commands, (recorded) => [...recorded, command]);
        return result;
      }
      if (thread && command.type === "thread.pull-request.link") {
        const links = thread.pullRequests;
        const same = (link: ThreadPullRequestLink) => threadPullRequestKeysEqual(link, command);
        if (!links.some((link) => same(link) && link.source !== "stack-dismissed")) {
          thread = {
            ...thread,
            pullRequests: [
              ...links.filter((link) => !same(link)),
              makeLink(command.number, {
                host: command.host,
                repository: command.repository,
                url: command.url,
                source: command.source,
              }),
            ],
          };
        }
      }
      yield* Ref.update(commands, (recorded) => [...recorded, command]);
      return { sequence: 1, storedEvents: [] };
    });
  const layerDependencies = Layer.mergeAll(
    AgentPullRequestEnds.layer,
    Layer.succeed(
      PullRequestSyncReactor.PullRequestSyncReactor,
      PullRequestSyncReactor.PullRequestSyncReactor.of({
        start: () => Effect.die("unused"),
        drain: Effect.void,
        requestSync: () => Effect.void,
      }),
    ),
    Layer.mock(PullRequestWatchService.PullRequestWatchService)({}),
    Layer.mock(ProjectService.ProjectService)({
      getShell: () => Effect.succeed(Option.fromNullishOr(project)),
      listShells: () => Effect.succeed(options.projects ?? (project ? [project] : [])),
    }),
    Layer.mock(PullRequestReviewGuideService.PullRequestReviewGuideService)({
      get: () => Effect.succeed(NO_GUIDE),
      generate: (input) =>
        Ref.update(guideRequests, (recorded) => [...recorded, input]).pipe(
          Effect.andThen(
            options.generate?.(input) ??
              Effect.succeed({
                ...NO_GUIDE,
                run: {
                  _tag: "Running" as const,
                  headSha: "head-1",
                  startedAt: "2026-10-11T00:00:00.000Z",
                },
                started: true,
              }),
          ),
        ),
    }),
    Layer.mock(Orchestrator.OrchestratorV2)({
      getThreadShell:
        options.engine?.getThreadShell ??
        ((id) =>
          Effect.succeed(
            id === thread?.id
              ? {
                  ...v2PullRequestThread(thread),
                  ...(options.purposeSelection
                    ? { purposeSelection: options.purposeSelection }
                    : {}),
                  ...(options.purposeDeliveries === undefined
                    ? {}
                    : { purposeDeliveries: options.purposeDeliveries }),
                }
              : null,
          )),
      dispatch,
    }),
    Layer.mock(PullRequestService.PullRequestService)({
      addressedProject: () => Effect.succeed(project ?? undefined),
      linkStack: () => Effect.succeed(null),
      ...options.pullRequests,
      pollsChecks: options.pullRequests?.pollsChecks ?? (() => false),
    }),
    Layer.mock(GitManager.GitManager)({
      pullRequestDetail: ({ reference }) =>
        options.pullRequests?.detail?.({ ...reference, allowStale: false }) ??
        Effect.die("pullRequests.detail is not mocked"),
      ...options.git,
    }),
    Layer.mock(WorkspaceFolders.WorkspaceFolders)({
      forThread: () =>
        Effect.succeed({
          folders: (project?.trackedFolders ?? []).map((folder) => ({
            name: folder.name,
            path: folder.path,
            isGitRepository: true,
          })),
          extraRoots: [],
        }),
    }),
    options.engine
      ? SecureRandom.layerWebCrypto
      : Layer.succeed(SecureRandom.SecureRandom, testCrypto),
    NodeServices.layer,
    ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-prs-fork-" }).pipe(
      Layer.provide(NodeServices.layer),
    ),
    ServerSettings.layerTest({}, options.managedPolicy),
    options.receipts
      ? Layer.succeed(McpRequestReceipts, options.receipts)
      : Layer.mock(McpRequestReceipts)({
          latestPrRemoval: () =>
            Effect.succeed(
              options.removedUrl === undefined
                ? undefined
                : { url: options.removedUrl, batchState: null },
            ),
        }),
    Layer.mock(ThreadManagementService)({
      getThreadShell: (id) =>
        Effect.gen(function* () {
          const shell = McpToolAccessTestkit.liveThreadShell(id);
          const selection = options.engine
            ? (yield* options.engine.getThreadShell(id))?.purposeSelection
            : options.purposeSelection;
          return { ...shell, ...(selection ? { purposeSelection: selection } : {}) };
        }),
      withAgentLinkLock: (_id, effect) => effect,
    }),
  );
  const toolkit = yield* PullRequestsToolkit.pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(PullRequestsHandlers.layer).pipe(
        Layer.provide(layerDependencies),
      ),
    ),
  );
  const call = <Name extends keyof typeof PullRequestsToolkit.tools>(
    name: Name,
    params: Parameters<typeof toolkit.handle<Name>>[1],
    capabilities: ReadonlyArray<McpInvocationContext.McpCapability> = ["pull-requests"],
  ) =>
    toolkit.handle(name, params).pipe(
      Stream.unwrap,
      Stream.runCollect,
      Effect.map(
        (chunk) => chunk.at(-1)!.result as Tool.Success<(typeof PullRequestsToolkit.tools)[Name]>,
      ),
      Effect.provideService(McpInvocationContext.McpInvocationContext, invocation(capabilities)),
      Effect.provide(layerDependencies),
    );
  return { commands, guideRequests, call };
});

// Fork: purpose selection follows linked PRs (execution-purpose). These cases need the
// thread link state and request receipts the fork harness above simulates.
describe("pull request toolkit handlers (fork)", () => {
  it.effect("uses the stored URL when a competing link wins before dispatch", () =>
    Effect.gen(function* () {
      const visible: ThreadPullRequestLink[] = [];
      const url = "https://github.com/t3tools/t3code/pull/5";
      const harness = yield* makeHarness({
        thread: makeThread(visible),
        reject: (command) => {
          if (command.type === "thread.pull-request.link")
            visible.push(makeLink(5, { url: url + "/files" }));
          return null;
        },
      });
      yield* harness.call("link_pull_request", { url });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.link" },
      ]);
    }),
  );

  it.effect("a mismatched stored PR URL cannot select or clear its unrelated reference", () =>
    Effect.gen(function* () {
      const key = { host: "github.com", repository: "t3tools/t3code", number: 5 };
      for (const [kind, path] of [
        ["issue", "issues"],
        ["pr", "pull"],
      ] as const) {
        const url = `https://github.com/t3tools/t3code/${path}/9`;
        const thread = makeThread([makeLink(5, { url, headBranch: "feature" })]);
        const link = yield* makeHarness({ thread });
        yield* link.call("link_pull_request", key);
        expect(yield* Ref.get(link.commands)).toEqual([]);
        const purposeSelection = {
          revision: 1,
          scope: { type: "single" as const, reference: { ...key, kind, number: 9 } },
        };
        const remove = yield* makeHarness({ thread, purposeSelection });
        yield* remove.call("unlink_pull_request", key);
        expect(yield* Ref.get(remove.commands)).toMatchObject([
          { type: "thread.pull-request.unlink", number: 5 },
        ]);
        const batch = yield* makeHarness({ thread, purposeSelection });
        yield* batch.call("unlink_pull_requests", { states: ["open"] });
        expect(yield* Ref.get(batch.commands)).toMatchObject([
          { type: "thread.pull-request.unlink", number: 5 },
        ]);
      }
    }),
  );

  it.effect("an already linked PR can declare a purpose without using the thread selection", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ thread: makeThread([makeLink(123)]) });
      const purpose = {
        host: "GitHub.com",
        repository: "Other/Outcome",
        kind: "issue" as const,
        number: 11,
      };
      const result = yield* harness.call("link_pull_request", {
        url: "https://github.com/t3tools/t3code/pull/123",
        purposeDelivery: { version: 1, purpose },
      });
      expect(result).toMatchObject({
        alreadyLinked: true,
        purposeDelivery: {
          version: 1,
          purpose: { ...purpose, host: "github.com", repository: "other/outcome" },
        },
      });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.link", purposeDelivery: { version: 1, purpose } },
        {
          type: "thread.metadata.update",
          purposeSelection: { scope: { reference: { kind: "pr", number: 123 } } },
        },
      ]);
    }),
  );

  it.effect("treats a duplicate link as alreadyLinked rather than an error", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({
        thread: makeThread([makeLink(123)]),
        reject: (command) =>
          command.type === "thread.pull-request.link" ? "already linked" : null,
      });
      const result = yield* harness.call("link_pull_request", {
        url: "https://github.com/t3tools/t3code/pull/123",
      });
      if ("type" in result) throw new Error("Unkeyed calls keep their legacy result.");
      expect(result.alreadyLinked).toBe(true);
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        {
          type: "thread.metadata.update",
          purposeSelection: {
            expectedRevision: 0,
            scope: { type: "single", reference: { kind: "pr", number: 123 } },
          },
        },
      ]);
    }),
  );

  it.effect("unlinks a linked pull request and reports a missing one as wasLinked=false", () =>
    Effect.gen(function* () {
      const purposeSelection = {
        revision: 1,
        scope: {
          type: "single",
          reference: { kind: "pr", host: "github.com", repository: "t3tools/t3code", number: 5 },
        },
      } as const;
      const harness = yield* makeHarness({
        thread: makeThread([makeLink(5)]),
        purposeSelection,
        reject: (command) =>
          command.type === "thread.pull-request.unlink" && command.number !== 5
            ? "not linked"
            : null,
      });
      const linked = yield* harness.call("unlink_pull_request", {
        url: "https://github.com/t3tools/t3code/pull/5/files",
      });
      expect(linked).toMatchObject({
        host: "github.com",
        repository: "t3tools/t3code",
        number: 5,
        wasLinked: true,
      });
      const alias = "https://github.com/t3tools/t3code/pull/5/files";
      const interrupted = yield* makeHarness({
        purposeSelection,
        removedUrl: "https://github.com/t3tools/t3code/pull/5",
      });
      yield* interrupted.call("unlink_pull_request", { url: alias });
      expect(yield* Ref.get(interrupted.commands)).toMatchObject([
        {
          type: "thread.metadata.update",
          purposeSelection: { scope: { type: "unscoped", reason: "deliberate" } },
        },
      ]);
      const unsupported = yield* makeHarness({
        purposeSelection,
        thread: makeThread([makeLink(5, { url: alias })]),
      });
      yield* unsupported.call("unlink_pull_request", { url: alias });
      const removed = yield* Ref.get(unsupported.commands);
      expect(removed).toMatchObject([{ type: "thread.pull-request.unlink" }]);
      const replay = yield* makeHarness({ purposeSelection, removedUrl: alias });
      yield* replay.call("unlink_pull_request", { url: alias });
      expect(yield* Ref.get(replay.commands)).toEqual([]);
      const missing = yield* harness.call("unlink_pull_request", {
        url: "https://github.com/t3tools/t3code/pull/9",
      });
      if ("type" in missing) throw new Error("Unkeyed calls keep their legacy result.");
      expect(missing.wasLinked).toBe(false);
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.unlink", number: 5 },
        {
          type: "thread.metadata.update",
          purposeSelection: {
            expectedRevision: 1,
            scope: { type: "unscoped", reason: "deliberate" },
          },
        },
      ]);
    }),
  );

  it.effect("a keyed unlink uses the URL present when removal is accepted", () =>
    Effect.gen(function* () {
      const receipts = yield* McpRequestReceipts;
      const url = "https://github.com/t3tools/t3code/pull/5";
      const scope = invocation(["pull-requests"]);
      const key = yield* receipts.identify(scope, "unlink_pull_request", { url }, "remove-five");
      const purposeSelection = {
        revision: 1,
        scope: {
          type: "single",
          reference: { kind: "pr", host: "github.com", repository: "t3tools/t3code", number: 5 },
        },
      } as const;
      const interrupted = yield* makeHarness({
        receipts,
        purposeSelection,
        reject: (command) =>
          command.type === "thread.pull-request.unlink" ? "stopped before dispatch" : null,
      });
      yield* interrupted
        .call("unlink_pull_request", { url })
        .pipe(Effect.provideService(CurrentRequest, key), Effect.flip);
      const retry = yield* makeHarness({
        receipts,
        purposeSelection,
        thread: makeThread([makeLink(5, { url: url + "/files" })]),
      });
      yield* retry
        .call("unlink_pull_request", { url })
        .pipe(Effect.provideService(CurrentRequest, key));
      expect(yield* Ref.get(retry.commands)).toMatchObject([
        { type: "thread.pull-request.unlink", number: 5 },
      ]);
    }).pipe(
      Effect.provide(
        receiptLayer.pipe(
          Layer.provide(Layer.merge(Sqlite.layerMemory, SecureRandom.layerWebCrypto)),
        ),
      ),
    ),
  );

  it.effect(
    "reports a dismissed stack member as not linked but still withdraws a stale delivery",
    () =>
      Effect.gen(function* () {
        const delivered = (number: number) =>
          ({
            version: 1 as const,
            purpose: { host: "github.com", repository: "t3tools/t3code", kind: "issue", number: 1 },
            pullRequest: { host: "github.com", repository: "t3tools/t3code", kind: "pr", number },
            declaredAt: "2026-08-20T00:00:00.000Z",
          }) as const;
        const harness = yield* makeHarness({
          thread: makeThread([makeLink(9, { source: "stack-dismissed" })]),
          purposeDeliveries: [delivered(7)],
        });
        for (const number of [9, 7]) {
          const result = yield* harness.call("unlink_pull_request", {
            repository: "t3tools/t3code",
            number,
          });
          if ("type" in result) throw new Error("Unkeyed calls keep their legacy result.");
          expect(result.wasLinked).toBe(false);
        }
        expect(yield* Ref.get(harness.commands)).toMatchObject([
          { type: "thread.pull-request.unlink", number: 7 },
        ]);
      }),
  );

  it.effect("linking a PR on another thread leaves its purpose alone", () =>
    Effect.gen(function* () {
      const id = ThreadId.make("other");
      const harness = yield* makeHarness({ thread: { ...makeThread([]), id } });
      yield* harness.call("link_pull_request", {
        threadId: id,
        url: "https://github.com/t3tools/t3code/pull/123",
      });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.link", threadId: id },
      ]);
    }),
  );

  it.effect("links several pull requests in one call", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({
        thread: makeThread([makeLink(1), { ...makeLink(2), source: "stack-dismissed" }]),
      });
      const url = (number: number) => `https://github.com/t3tools/t3code/pull/${number}`;
      const result = yield* harness.call("link_pull_requests", {
        urls: [url(1), url(2), url(3), url(3), "https://example.com/not-a-pr"],
      });
      expect(result).toEqual({
        linked: [{ host: "github.com", repository: "t3tools/t3code", numbers: [2, 3] }],
        alreadyLinked: [{ host: "github.com", repository: "t3tools/t3code", numbers: [1] }],
        linkedCount: 3,
        invalidUrls: ["https://example.com/not-a-pr"],
      });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.link", number: 2, source: "agent" },
        { type: "thread.pull-request.link", number: 3, source: "agent" },
      ]);
      yield* harness.call("link_pull_requests", { urls: [url(1)] });
      expect((yield* Ref.get(harness.commands)).at(-1)).toMatchObject({
        type: "thread.metadata.update",
        purposeSelection: { scope: { type: "single", reference: { kind: "pr", number: 1 } } },
      });
    }),
  );

  it.effect(
    "a repeated state filter clears a selected PR removed before the metadata write failed",
    () =>
      Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const receipts = yield* McpRequestReceipts;
        const modelSelection = makeThread([]).modelSelection;
        yield* engine.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create-pr-thread"),
          threadId: THREAD_ID,
          projectId: PROJECT_ID,
          title: "PR removal",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
        const pr = { host: "github.com", repository: "t3tools/t3code", number: 3 };
        const url = "https://github.com/t3tools/t3code/pull/3";
        const reference = { ...pr, kind: "pr" as const };
        yield* engine.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("select-three"),
          threadId: THREAD_ID,
          purposeSelection: { expectedRevision: 0, scope: { type: "single", reference } },
        });
        const link = (url: string, id: string) =>
          Effect.gen(function* () {
            yield* engine.dispatch({
              type: "thread.pull-request.link",
              ...pr,
              url,
              source: "manual",
              threadId: THREAD_ID,
              commandId: CommandId.make("link-" + id),
            });
            yield* engine.dispatch({
              type: "thread.pull-request-link.sync",
              ...pr,
              threadId: THREAD_ID,
              commandId: CommandId.make("sync-" + id),
              snapshot: makeLink(3, { headBranch: "selected" }).snapshot!,
              stack: null,
            });
          });
        const harness = yield* makeHarness({ engine, receipts });
        const interrupted = yield* makeHarness({
          engine,
          receipts,
          reject: (command) =>
            command.type === "thread.metadata.update" ? "interrupted write" : null,
        });
        for (const next of ["batch", "keyed", "manual", "retry"] as const) {
          yield* link(url, next);
          yield* interrupted.call("unlink_pull_requests", { states: ["open"] }).pipe(Effect.flip);
          if (next === "retry") {
            yield* harness.call("unlink_pull_requests", { states: ["closed"] });
            expect((yield* engine.getThreadShell(THREAD_ID))?.purposeSelection?.scope).toEqual({
              type: "single",
              reference,
            });
          } else {
            yield* link(url + "/files", next + "-alias");
            if (next === "batch") {
              yield* harness.call("unlink_pull_requests", { states: ["open"] });
            } else if (next === "keyed") {
              const input = { url };
              const key = yield* receipts.identify(
                invocation(["pull-requests"]),
                "unlink_pull_request",
                input,
                "remove-alias",
              );
              yield* harness
                .call("unlink_pull_request", input)
                .pipe(Effect.provideService(CurrentRequest, key));
            } else {
              yield* engine.dispatch({
                type: "thread.pull-request.unlink",
                ...pr,
                threadId: THREAD_ID,
                commandId: CommandId.make("manual-unlink"),
              });
            }
          }
          expect((yield* engine.getThreadShell(THREAD_ID))?.pullRequests).toMatchObject([
            { ...pr, source: "stack-dismissed", snapshot: null, stack: null },
          ]);
          yield* harness.call("unlink_pull_requests", { states: ["open"] });
          expect((yield* engine.getThreadShell(THREAD_ID))?.purposeSelection?.scope).toEqual(
            next === "retry"
              ? { type: "unscoped", reason: "deliberate" }
              : { type: "single", reference },
          );
        }
        yield* link(url, "historical");
        yield* harness.call("link_pull_request", { url });
        const key = yield* receipts.identify(
          invocation(["pull-requests"]),
          "unlink_pull_request",
          { url },
          "historical",
        );
        const unlink = (client: typeof harness) =>
          client
            .call("unlink_pull_request", { url })
            .pipe(Effect.provideService(CurrentRequest, key));
        yield* unlink(harness);
        yield* harness.call("link_pull_request", { url });
        const failure = new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "Receipt read failed",
        });
        const unavailable = yield* makeHarness({
          engine,
          receipts: { ...receipts, hasCommandReceipt: () => Effect.fail(failure) },
        });
        expect(yield* unlink(unavailable).pipe(Effect.result)).toMatchObject({ _tag: "Failure" });
        expect((yield* engine.getThreadShell(THREAD_ID))?.purposeSelection?.scope).toEqual({
          type: "single",
          reference,
        });
        yield* unlink(harness);
        const final = yield* engine.getThreadShell(THREAD_ID);
        expect(final?.pullRequests?.map((link) => link.url)).toEqual([url]);
        expect(final?.purposeSelection?.scope).toEqual({ type: "single", reference });
      }).pipe(
        Effect.provide(
          Layer.merge(
            ProviderReplayHarness.layerWithRegistry(
              { name: "pr-unlink-recovery" },
              ProviderAdapterRegistry.layerFromAdapters([]),
              { databaseLayer: Sqlite.layerMemory, runEffectWorker: false },
            ),
            receiptLayer.pipe(
              Layer.provide(Layer.merge(Sqlite.layerMemory, SecureRandom.layerWebCrypto)),
            ),
          ),
        ),
      ),
  );

  it.effect("unlinks every visible pull request in the given states in one call", () =>
    Effect.gen(function* () {
      const withState = (number: number, state: "open" | "closed" | "merged") => {
        const link = makeLink(number, { headBranch: `branch-${number}` });
        return { ...link, snapshot: { ...link.snapshot!, state } };
      };
      const harness = yield* makeHarness({
        purposeSelection: {
          revision: 2,
          scope: {
            type: "single",
            reference: { kind: "pr", host: "github.com", repository: "t3tools/t3code", number: 3 },
          },
        },
        thread: makeThread([
          withState(1, "merged"),
          withState(2, "open"),
          withState(3, "closed"),
          makeLink(4),
          { ...withState(5, "merged"), source: "stack-dismissed" },
        ]),
      });
      const result = yield* harness.call("unlink_pull_requests", {
        states: ["closed", "merged"],
      });
      expect(result).toEqual({
        unlinked: [
          { host: "github.com", repository: "t3tools/t3code", state: "merged", numbers: [1] },
          { host: "github.com", repository: "t3tools/t3code", state: "closed", numbers: [3] },
        ],
        unlinkedCount: 2,
        remaining: 2,
      });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.unlink", number: 1 },
        { type: "thread.pull-request.unlink", number: 3 },
        {
          type: "thread.metadata.update",
          purposeSelection: {
            expectedRevision: 2,
            scope: { type: "unscoped", reason: "deliberate" },
          },
        },
      ]);
    }),
  );

  it.effect("opens a PR from the thread's worktree and links it even if dismissed", () =>
    Effect.gen(function* () {
      const opened: Array<{
        readonly cwd: string;
        readonly draft: boolean | undefined;
        readonly private: boolean | undefined;
      }> = [];
      const harness = yield* makeHarness({
        thread: {
          ...makeThread([makeLink(43, { source: "stack-dismissed" })]),
          worktreePath: "/workspace/worktree",
        },
        git: {
          createPullRequest: (input) =>
            Effect.sync(() =>
              opened.push({ cwd: input.cwd, draft: input.draft, private: input.private }),
            ).pipe(
              Effect.as({
                status: "created" as const,
                url: "https://github.com/t3tools/t3code/pull/43",
                number: 43,
                baseBranch: "main",
                headBranch: "tools",
                title: input.title,
              }),
            ),
        },
      });
      const result = yield* harness.call("pull_request_create", {
        title: "Add tools",
        body: "Adds tools.",
        draft: true,
        private: true,
      });
      expect(result).toMatchObject({ number: 43, created: true });
      expect(opened).toEqual([{ cwd: "/workspace/worktree", draft: true, private: true }]);
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.link", number: 43, source: "created" },
        {
          type: "thread.metadata.update",
          purposeSelection: { scope: { type: "single", reference: { kind: "pr", number: 43 } } },
        },
      ]);
    }),
  );
});
