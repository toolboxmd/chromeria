import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { AcpTransportError } from "effect-acp/errors";

import { isAntigravityTextGenerationAvailable } from "../textGeneration/AntigravityTextGeneration.ts";
import { prepareAntigravityRuntimeProfile } from "./antigravityAuthSupport.ts";

const authFiles = ["antigravity-oauth-token", "acp_token.json", "installation_id"] as const;

export function resolveAntigravityHelperProfileDirectory(
  path: Path.Path,
  profileDirectory: string,
) {
  return `${path.resolve(profileDirectory)}-helper`;
}

export const prepareAntigravityHelperProfile = Effect.fn("prepareAntigravityHelperProfile")(
  function* (input: Parameters<typeof prepareAntigravityRuntimeProfile>[0]) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const instanceAcp = path.join(path.resolve(input.profileDirectory), "antigravity-acp");
    const helperDirectory = resolveAntigravityHelperProfileDirectory(path, input.profileDirectory);
    const helperAcp = path.join(helperDirectory, "antigravity-acp");
    const helperConfig = path.join(helperDirectory, "config");
    const readEntry = (file: string) =>
      fs.lstat(file).pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined));

    return yield* Effect.gen(function* () {
      for (const directory of [helperDirectory, helperConfig]) {
        const entry = yield* readEntry(directory);
        if (entry !== undefined && entry.type !== "Directory") {
          return yield* new AcpTransportError({
            detail: "Antigravity helpers require their own profile and config directories.",
            cause: undefined,
          });
        }
      }

      const plugins = path.join(helperConfig, "plugins");
      const pluginEntry = yield* readEntry(plugins);
      if (
        (pluginEntry !== undefined &&
          (pluginEntry.type !== "Directory" || (yield* fs.readDirectory(plugins)).length > 0)) ||
        !(yield* isAntigravityTextGenerationAvailable(helperDirectory))
      ) {
        return yield* new AcpTransportError({
          detail: "Antigravity helpers require a profile free of hooks, plugins and MCP servers.",
          cause: undefined,
        });
      }

      // agy can prune plugin_data on startup. Migrate the directory link before any writes.
      if ((yield* readEntry(helperAcp))?.type === "SymbolicLink") {
        yield* fs.remove(helperAcp, { force: true }).pipe(
          Effect.catch((error) =>
            Effect.gen(function* () {
              const entry = yield* readEntry(helperAcp);
              if (entry !== undefined && entry.type !== "Directory") return yield* error;
            }),
          ),
        );
      }
      const settings = yield* readEntry(path.join(helperAcp, "settings.json"));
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
      for (const name of authFiles) {
        const source = path.join(instanceAcp, name);
        const destination = path.join(helperAcp, name);
        const sourceEntry = yield* readEntry(source);
        const destinationEntry = yield* readEntry(destination);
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
        if (profile.platform === "win32") {
          if (destinationEntry?.type === "SymbolicLink") {
            yield* fs.remove(destination, { force: true });
          }
          yield* Effect.scoped(
            Effect.gen(function* () {
              const temporaryDirectory = yield* fs.makeTempDirectoryScoped({
                directory: helperAcp,
                prefix: "t3-auth-",
              });
              const copy = path.join(temporaryDirectory, name);
              yield* fs.copyFile(source, copy);
              yield* fs.rename(copy, destination);
            }),
          );
          continue;
        }
        const readDestinationLink = () =>
          fs.readLink(destination).pipe(
            Effect.map((target) => path.resolve(helperAcp, target)),
            Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined),
          );
        if (
          destinationEntry?.type === "SymbolicLink" &&
          (yield* readDestinationLink()) === source
        ) {
          continue;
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
