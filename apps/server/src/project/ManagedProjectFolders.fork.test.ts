import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Scope from "effect/Scope";

import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as RuntimeLayer from "../orchestration-v2/runtimeLayer.ts";
import * as NativeReceipts from "../orchestration-v2/CommandReceiptStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as SqlClient from "effect/sql/SqlClient";
import { requestDigest } from "../mcp/McpRequestReceipts.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";
import * as ManagedProjectFolders from "./ManagedProjectFolders.ts";

const layerGitWorkflow = (vcsProcess?: Layer.Layer<VcsProcess.VcsProcess>) =>
  GitWorkflow.layerGitOnly.pipe(
    Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(vcsProcess ?? VcsProcess.layer))),
  );

const layerEnrichment = ProjectEnrichmentService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
        resolve: () => Effect.succeed(null),
      }),
      Layer.succeed(ProjectFaviconResolver.ProjectFaviconResolver, {
        invalidate: () => Effect.void,
        resolvePath: () => Effect.succeed(null),
      }),
    ),
  ),
);

const layerRealGit = GitVcsDriver.layer.pipe(Layer.provide(VcsProcess.layer));

interface HarnessOptions {
  readonly disk?: boolean;
  readonly fileSystem?: (real: FileSystem.FileSystem) => FileSystem.FileSystem;
  /** The processes repository detection runs, such as a machine with no Git. */
  readonly vcsProcess?: Layer.Layer<VcsProcess.VcsProcess>;
  readonly projects?: (
    real: ProjectService.ProjectService["Service"],
  ) => ProjectService.ProjectService["Service"];
}

const layer = (baseDir: string, options?: HarnessOptions) =>
  ManagedProjectFolders.layer.pipe(
    Layer.provide(NativeReceipts.layer),
    Layer.provide(
      options?.projects === undefined
        ? Layer.empty
        : Layer.effect(
            ProjectService.ProjectService,
            ProjectService.ProjectService.pipe(Effect.map(options.projects)),
          ),
    ),
    Layer.provideMerge(RuntimeLayer.layerProjectService),
    Layer.provideMerge(layerEnrichment),
    Layer.provideMerge(WorkspacePaths.layer),
    Layer.provideMerge(layerGitWorkflow(options?.vcsProcess)),
    Layer.provideMerge(layerRealGit),
    Layer.provideMerge(
      options?.disk ? SqlitePersistence.layerConfig : SqlitePersistence.layerMemory,
    ),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provideMerge(ServerConfig.layerTest(baseDir, baseDir)),
    Layer.provideMerge(NodeCrypto.layer),
    Layer.provideMerge(
      options?.fileSystem === undefined
        ? Layer.empty
        : Layer.effect(
            FileSystem.FileSystem,
            FileSystem.FileSystem.pipe(Effect.map(options.fileSystem)),
          ),
    ),
    Layer.provideMerge(NodeServices.layer),
  );

const withScratch = <A, E>(
  body: (input: {
    readonly baseDir: string;
  }) => Effect.Effect<
    A,
    E,
    | ManagedProjectFolders.ManagedProjectFolders
    | ProjectService.ProjectService
    | ServerSettings.ServerSettingsService
    | SqlClient.SqlClient
    | NodeServices.NodeServices
    | Scope.Scope
  >,
  options?: HarnessOptions,
) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const baseDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-managed-folders-" });
    return yield* body({ baseDir }).pipe(Effect.provide(layer(baseDir, options)));
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

it.effect(
  "named382: recovers the same native project after its committed-create reply was lost",
  () => {
    let lose = true;
    return withScratch(
      ({ baseDir }) =>
        Effect.gen(function* () {
          const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
          const projects = yield* ProjectService.ProjectService;
          const request = {
            id: "a".repeat(64),
            generation: "original-grant",
            inputDigest: "b".repeat(64),
            clientRequestId: "named-once",
          };
          const first = yield* Effect.result(
            folders.createNamedProject({ name: "Exactly once", request }),
          );
          assert.equal(first._tag, "Failure");
          const retried = yield* ManagedProjectFolders.ManagedProjectFolders.pipe(
            Effect.flatMap((rebuilt) =>
              rebuilt.createNamedProject({ name: "Exactly once", request }),
            ),
            Effect.provide(layer(baseDir, { disk: true })),
          );
          assert.equal((yield* projects.snapshot).projects.length, 1);
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          assert.deepEqual(yield* fs.readDirectory(path.join(baseDir, "projects")), [
            "exactly-once",
          ]);
          const readme = path.join(retried.workspaceRoot, "README.md");
          yield* fs.writeFileString(readme, "later independent local work");
          const replay = yield* folders.createNamedProject({ name: "Exactly once", request });
          assert.deepEqual(replay, retried);
          assert.equal(yield* fs.readFileString(readme), "later independent local work");
          const changed = yield* Effect.result(
            folders.createNamedProject({
              name: "Changed",
              request: { ...request, inputDigest: "c".repeat(64) },
            }),
          );
          assert.equal(changed._tag, "Failure");
        }),
      {
        disk: true,
        projects: (real) => ({
          ...real,
          create: (input) =>
            real.create(input).pipe(
              Effect.flatMap((project) => {
                if (!lose) return Effect.succeed(project);
                lose = false;
                return Effect.fail(
                  new ProjectService.ProjectOperationError({
                    operation: "dispatch-project-command",
                    projectId: input.projectId,
                    cause: "Fixture lost the committed create reply",
                  }),
                );
              }),
            ),
        }),
      },
    );
  },
);

it.effect(
  "named382: an ambiguous folder claim is retained and never scaffolded or allocated again",
  () => {
    let claims = 0;
    return withScratch(
      ({ baseDir }) =>
        Effect.gen(function* () {
          const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
          const projects = yield* ProjectService.ProjectService;
          const fs = yield* FileSystem.FileSystem;
          const request = {
            id: "d".repeat(64),
            generation: "original",
            inputDigest: "e".repeat(64),
            clientRequestId: "named-crash",
          };
          const first = yield* Effect.result(
            folders.createNamedProject({ name: "Crash staged", request }),
          );
          assert.equal(first._tag, "Failure");
          if (first._tag === "Failure") assert.equal(first.failure._tag, "OrchestratorMcpFailure");
          assert.equal(claims, 1);
          const rebuilt = yield* ManagedProjectFolders.ManagedProjectFolders.pipe(
            Effect.flatMap((owner) => owner.createNamedProject({ name: "Crash staged", request })),
            Effect.result,
            Effect.provide(layer(baseDir, { disk: true })),
          );
          assert.equal(rebuilt._tag, "Failure");
          if (rebuilt._tag === "Failure")
            assert.equal(
              rebuilt.failure._tag === "OrchestratorMcpFailure"
                ? rebuilt.failure.code
                : "wrong-error",
              "outcome_unknown",
            );
          assert.equal(claims, 1);
          assert.deepEqual(yield* fs.readDirectory(`${baseDir}/projects`), ["crash-staged"]);
          assert.deepEqual(yield* fs.readDirectory(`${baseDir}/projects/crash-staged`), []);
          assert.deepEqual((yield* projects.snapshot).projects, []);
        }),
      {
        disk: true,
        fileSystem: (real) => ({
          ...real,
          makeDirectory: (path, options) =>
            real.makeDirectory(path, options).pipe(
              Effect.tap(() => {
                if (!path.endsWith("/projects/crash-staged") || options?.recursive === true)
                  return Effect.void;
                claims++;
                return Effect.fail(
                  PlatformError.systemError({
                    _tag: "Unknown",
                    module: "FileSystem",
                    method: "makeDirectory",
                    description: "Isolated failure after the real folder claim",
                  }),
                );
              }),
            ),
        }),
      },
    );
  },
);

it.effect("a keyed project goes in the chosen folder, and a retry keeps it", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const chosen = yield* fs.makeTempDirectoryScoped({ prefix: "t3-chosen-projects-" });
    yield* withScratch(({ baseDir }) =>
      Effect.gen(function* () {
        const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
        const settings = yield* ServerSettings.ServerSettingsService;
        const keyed = (name: string, id: string) =>
          folders.createNamedProject({
            name,
            useProjectsFolder: true,
            request: {
              id: id.repeat(64),
              generation: "original",
              inputDigest: id.repeat(64),
              clientRequestId: `chosen-${id}`,
            },
          });
        yield* settings.updateSettings({ addProjectBaseDirectory: chosen });
        const created = yield* keyed("Chosen", "a");
        assert.equal(created.workspaceRoot, path.join(chosen, "chosen"));
        assert.match(created.projectId, /^named-project-/);

        // A missing folder refuses before anything is recorded, so the same key works later.
        const unplugged = path.join(chosen, "unplugged");
        yield* settings.updateSettings({ addProjectBaseDirectory: unplugged });
        assert.deepEqual(yield* keyed("Chosen", "a"), created);
        const refused = yield* Effect.flip(keyed("Later", "b"));
        assert.equal(refused._tag, "NamedProjectsRootError");
        assert.isFalse(yield* fs.exists(unplugged));
        yield* settings.updateSettings({ addProjectBaseDirectory: "" });
        assert.equal(
          (yield* keyed("Later", "b")).workspaceRoot,
          path.join(baseDir, "projects", "later"),
        );

        // A request the previous build recorded keeps its own project id.
        const sql = yield* SqlClient.SqlClient;
        const oldId = `project:mcp:${"c".repeat(64)}`;
        yield* sql`INSERT INTO managed_project_requests
          SELECT ${"c".repeat(64)}, generation, ${"c".repeat(64)}, ${requestDigest("Older")},
            ${oldId}, ${`named-project:${oldId}`}, ${path.join(baseDir, "projects", "older")},
            'selected', NULL
          FROM managed_project_requests WHERE request_id = ${"a".repeat(64)}`;
        yield* settings.updateSettings({ addProjectBaseDirectory: chosen });
        const older = yield* keyed("Older", "c");
        assert.equal(older.projectId, oldId);
        assert.equal(older.workspaceRoot, path.join(baseDir, "projects", "older"));
      }),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
