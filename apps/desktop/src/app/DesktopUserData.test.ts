import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { clearStaleGpuCaches, resolveUserDataPath } from "./DesktopUserData.ts";

it.effect("copies only Windows Local State from the legacy Chromeria profile", () => {
  const sourceState = "/profiles/Chromeria/Local State";
  const destinationState = "/profiles/chromeria/Local State";
  const state = '{"os_crypt":{"encrypted_key":"test-encrypted-key"}}';
  const reads: string[] = [];
  const writes: Array<{ path: string; contents: string }> = [];
  const directories: string[] = [];
  return Effect.gen(function* () {
    assert.equal(
      yield* resolveUserDataPath({
        appDataDirectory: "/profiles",
        isDevelopment: false,
        platform: "win32",
      }),
      "/profiles/chromeria",
    );
    assert.deepEqual(reads, [sourceState]);
    assert.deepEqual(writes, [{ path: destinationState, contents: state }]);
    assert.deepEqual(directories, ["/profiles/chromeria"]);
  }).pipe(
    Effect.provideService(
      FileSystem.FileSystem,
      FileSystem.makeNoop({
        exists: (path) => Effect.succeed(path === sourceState),
        readFileString: (path) =>
          Effect.sync(() => {
            reads.push(path);
            return state;
          }),
        makeDirectory: (path) =>
          Effect.sync(() => {
            directories.push(path);
          }),
        writeFileString: (path, contents) =>
          Effect.sync(() => {
            writes.push({ path, contents });
          }),
      }),
    ),
    Effect.provide(NodeServices.layer),
  );
});

it.effect("preserves the existing Chromeria profile and locked databases on any filesystem", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "chromeria-profile-" });
    const destination = path.join(directory, "chromeria");
    const statePath = path.join(destination, "Local State");
    const lockPath = path.join(destination, "IndexedDB", "LOCK");
    const state = '{"os_crypt":{"encrypted_key":"existing-key"}}';
    yield* fs.makeDirectory(path.join(destination, "IndexedDB"), { recursive: true });
    yield* fs.writeFileString(statePath, state);
    yield* fs.writeFileString(lockPath, "running profile owns this database");
    for (const platform of ["win32", "darwin", "linux"] as const) {
      assert.equal(
        yield* resolveUserDataPath({
          appDataDirectory: directory,
          isDevelopment: false,
          platform,
        }),
        destination,
      );
      assert.equal(yield* fs.readFileString(statePath), state);
      assert.equal(yield* fs.readFileString(lockPath), "running profile owns this database");
    }
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const gpuCacheDirectories = [
  "GPUCache",
  "GrShaderCache",
  "ShaderCache",
  "DawnGraphiteCache",
  "DawnWebGPUCache",
  "GPUPersistentCache",
];

it.effect.each([{ profile: "written by Electron 44.10.0", marker: "44.10.0" }])(
  "clears GPU caches $profile once when Electron 44.10.1 starts",
  ({ marker }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const userDataPath = yield* fs.makeTempDirectoryScoped({ prefix: "t3-v2-gpu-cache-" });
      for (const name of gpuCacheDirectories) {
        yield* fs.makeDirectory(path.join(userDataPath, name), { recursive: true });
        yield* fs.writeFileString(path.join(userDataPath, name, "data_0"), "44.10.0 shaders");
      }
      yield* fs.makeDirectory(path.join(userDataPath, "Local Storage"), { recursive: true });
      yield* fs.writeFileString(path.join(userDataPath, "Local Storage", "LOCK"), "profile");
      yield* fs.writeFileString(path.join(userDataPath, "Local State"), "profile");
      if (marker !== undefined) {
        yield* fs.writeFileString(path.join(userDataPath, "gpu-cache-electron-version"), marker);
      }

      yield* clearStaleGpuCaches({ userDataPath, electronVersion: "44.10.1" });

      const survivingCaches: Array<string> = [];
      for (const name of gpuCacheDirectories) {
        if (yield* fs.exists(path.join(userDataPath, name))) survivingCaches.push(name);
      }
      assert.deepStrictEqual(survivingCaches, []);
      assert.equal(
        yield* fs.readFileString(path.join(userDataPath, "Local Storage", "LOCK")),
        "profile",
      );
      assert.equal(yield* fs.readFileString(path.join(userDataPath, "Local State")), "profile");

      yield* fs.makeDirectory(path.join(userDataPath, "GPUCache"));
      yield* fs.writeFileString(path.join(userDataPath, "GPUCache", "data_0"), "44.10.1 shaders");
      yield* clearStaleGpuCaches({ userDataPath, electronVersion: "44.10.1" });
      assert.equal(
        yield* fs.readFileString(path.join(userDataPath, "GPUCache", "data_0")),
        "44.10.1 shaders",
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
