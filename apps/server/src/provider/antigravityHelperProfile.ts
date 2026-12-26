import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { AcpTransportError } from "effect-acp/errors";

import { isAntigravityTextGenerationAvailable } from "./acp/AntigravityConfig.ts";
import { prepareAntigravityRuntimeProfile } from "./antigravityAuthSupport.ts";

const authFiles = [
  "antigravity-oauth-token",
  "antigravity-oauth-token-unified",
  "acp_token.json",
  "installation_id",
] as const;
const authCopyDirectoryPrefix = "t3-auth-";
const readEntry = (fs: FileSystem.FileSystem, file: string) =>
  fs.lstat(file).pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined));

export function resolveAntigravityHelperProfileDirectory(
  path: Path.Path,
  profileDirectory: string,
) {
  return `${path.resolve(profileDirectory)}-helper`;
}

export const isAntigravityHelperProfileAvailable = Effect.fn("isAntigravityHelperProfileAvailable")(
  function* (helperDirectory: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = path.join(helperDirectory, "config");
    for (const directory of [helperDirectory, config]) {
      const entry = yield* readEntry(fs, directory);
      if (entry !== undefined && entry.type !== "Directory") return false;
    }
    const plugins = path.join(config, "plugins");
    const pluginEntry = yield* readEntry(fs, plugins);
    if (
      pluginEntry !== undefined &&
      (pluginEntry.type !== "Directory" || (yield* fs.readDirectory(plugins)).length > 0)
    ) {
      return false;
    }
    return yield* isAntigravityTextGenerationAvailable(helperDirectory);
  },
);

const clearPrivateProfileAuth = Effect.fn("clearPrivateProfileAuth")(function* (
  privateDirectory: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const privateAcp = path.join(privateDirectory, "antigravity-acp");
  for (const directory of [privateDirectory, privateAcp]) {
    if ((yield* readEntry(fs, directory))?.type !== "Directory") return;
  }
  const entries = yield* fs.readDirectory(privateAcp);
  const copyDirectories = entries
    .filter((name) => name.startsWith(authCopyDirectoryPrefix))
    .map((name) => path.join(privateAcp, name));
  for (const directory of [privateAcp, ...copyDirectories]) {
    if ((yield* readEntry(fs, directory))?.type !== "Directory") continue;
    for (const name of authFiles) {
      yield* fs.remove(path.join(directory, name), { force: true });
    }
  }
});

/** Bare homes count too: `agy` replaces a linked token with its own file when it refreshes one. */
export const clearAntigravityPrivateAuth = Effect.fn("clearAntigravityPrivateAuth")(
  function* (input: { readonly profileDirectory: string; readonly bareDirectory: string }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const bareHomes = yield* fs
      .readDirectory(input.bareDirectory)
      .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed([])));
    for (const directory of [
      resolveAntigravityHelperProfileDirectory(path, input.profileDirectory),
      ...bareHomes.map((name) => path.join(input.bareDirectory, name)),
    ]) {
      yield* clearPrivateProfileAuth(directory);
    }
  },
);

/** Removes what the instance no longer has, then lists the auth files a private profile needs. */
const reconcileAntigravityAuthFiles = Effect.fn("reconcileAntigravityAuthFiles")(function* (
  instanceAcp: string,
  privateAcp: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const files = [];
  for (const name of authFiles) {
    const source = path.join(instanceAcp, name);
    const destination = path.join(privateAcp, name);
    const sourceEntry = yield* readEntry(fs, source);
    const destinationEntry = yield* readEntry(fs, destination);
    if (sourceEntry === undefined) {
      if (destinationEntry !== undefined) yield* fs.remove(destination, { force: true });
      continue;
    }
    if (sourceEntry.type !== "File") {
      return yield* new AcpTransportError({
        detail: "Antigravity instance authentication must use regular files.",
        cause: undefined,
      });
    }
    files.push({ name, source, destination, destinationEntry });
  }
  return files;
});

/** Points `destination` at `source`, replacing a copy or a link to anywhere else. */
const linkAntigravityAuthFile = Effect.fn("linkAntigravityAuthFile")(function* ({
  source,
  destination,
  destinationEntry,
}: {
  readonly source: string;
  readonly destination: string;
  readonly destinationEntry: FileSystem.File.Info | undefined;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const readDestinationLink = () =>
    fs.readLink(destination).pipe(
      Effect.map((target) => path.resolve(path.dirname(destination), target)),
      Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined),
    );
  if (destinationEntry?.type === "SymbolicLink" && (yield* readDestinationLink()) === source) {
    return;
  }
  if (destinationEntry !== undefined) yield* fs.remove(destination, { force: true });
  yield* fs.symlink(source, destination).pipe(
    Effect.catchReason("PlatformError", "AlreadyExists", (reason) =>
      Effect.gen(function* () {
        if ((yield* readDestinationLink()) !== source) {
          return yield* new AcpTransportError({
            detail: "Antigravity helper authentication link already points elsewhere.",
            cause: reason,
          });
        }
      }),
    ),
  );
});

/** Shares the instance's sign-in with a private profile by link only; no credential is copied. */
export const linkAntigravityAuthFiles = Effect.fn("linkAntigravityAuthFiles")(function* (
  instanceAcp: string,
  privateAcp: string,
) {
  for (const file of yield* reconcileAntigravityAuthFiles(instanceAcp, privateAcp)) {
    yield* linkAntigravityAuthFile(file);
  }
});

export const prepareAntigravityHelperProfile = Effect.fn("prepareAntigravityHelperProfile")(
  function* (input: Parameters<typeof prepareAntigravityRuntimeProfile>[0]) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const instanceAcp = path.join(path.resolve(input.profileDirectory), "antigravity-acp");
    const helperDirectory = resolveAntigravityHelperProfileDirectory(path, input.profileDirectory);
    const helperAcp = path.join(helperDirectory, "antigravity-acp");
    const helperConfig = path.join(helperDirectory, "config");
    return yield* Effect.gen(function* () {
      if (!(yield* isAntigravityHelperProfileAvailable(helperDirectory))) {
        return yield* new AcpTransportError({
          detail: "Antigravity helpers require a profile free of hooks, plugins and MCP servers.",
          cause: undefined,
        });
      }

      // agy can prune plugin_data on startup. Migrate the directory link before any writes.
      if ((yield* readEntry(fs, helperAcp))?.type === "SymbolicLink") {
        yield* fs.remove(helperAcp, { force: true }).pipe(
          Effect.catch((error) =>
            Effect.gen(function* () {
              const entry = yield* readEntry(fs, helperAcp);
              if (entry !== undefined && entry.type !== "Directory") return yield* error;
            }),
          ),
        );
      }
      const settings = yield* readEntry(fs, path.join(helperAcp, "settings.json"));
      if (settings !== undefined && settings.type !== "File") {
        return yield* new AcpTransportError({
          detail: "Antigravity helpers require their own runtime settings file.",
          cause: undefined,
        });
      }

      const profile = yield* prepareAntigravityRuntimeProfile({
        ...input,
        profileDirectory: helperDirectory,
      });
      yield* fs.makeDirectory(helperConfig, { recursive: true, mode: 0o700 });
      for (const file of yield* reconcileAntigravityAuthFiles(instanceAcp, helperAcp)) {
        const { name, source, destination, destinationEntry } = file;
        if (profile.platform === "win32") {
          if (destinationEntry?.type === "SymbolicLink") {
            yield* fs.remove(destination, { force: true });
          }
          yield* Effect.scoped(
            Effect.gen(function* () {
              const temporaryDirectory = yield* fs.makeTempDirectoryScoped({
                directory: helperAcp,
                prefix: authCopyDirectoryPrefix,
              });
              const copy = path.join(temporaryDirectory, name);
              yield* fs.copyFile(source, copy);
              yield* fs.rename(copy, destination).pipe(
                Effect.catchReason("PlatformError", "AlreadyExists", (reason) =>
                  Effect.gen(function* () {
                    if ((yield* readEntry(fs, destination))?.type !== "File") {
                      return yield* new AcpTransportError({
                        detail: "Antigravity helper authentication must replace a regular file.",
                        cause: reason,
                      });
                    }
                    yield* fs.remove(destination);
                    yield* fs.rename(copy, destination);
                  }),
                ),
              );
            }),
          );
          continue;
        }
        yield* linkAntigravityAuthFile(file);
      }
      return profile;
    }).pipe(
      Effect.catchTags({
        PlatformError: (cause) =>
          Effect.fail(
            new AcpTransportError({
              detail: "The Antigravity helper profile could not be prepared.",
              cause,
            }),
          ),
      }),
    );
  },
);
