import type { BareSupport } from "@t3tools/contracts/bareLaunch";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { AntigravityAuthMethod } from "@t3tools/contracts/settings";
import { bareHome } from "@t3tools/provider-core/server/BareProviderRuntime";
import { writeBareConfig } from "@t3tools/provider-core/server/bareLaunch";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { AcpTransportError } from "effect-acp/errors";

import { compareAntigravityVersions, parseAntigravityVersion } from "./acp/AntigravityConfig.ts";
import {
  antigravityAuthUsesBrowser,
  prepareAntigravityRuntimeProfile,
} from "./antigravityAuthSupport.ts";
import {
  isAntigravityHelperProfileAvailable,
  linkAntigravityAuthFiles,
} from "./antigravityHelperProfile.ts";

/** The first `agy acp` verified to honor `--agent` with a stripped agent file. */
const BARE_LAUNCH_RELEASE = [1, 5, 32] as const;
export const ANTIGRAVITY_BARE_TOOLS = [
  "read_file",
  "write_file",
  "edit_file",
  "run_command",
  "manage_task",
] as const;

export interface AntigravityBareHome {
  /** A private GEMINI_HOME, so nothing from the instance's profile is discovered. */
  readonly profileDirectory: string;
  readonly agentName: string;
}

export const antigravityBareDirectory = (stateDir: string, instanceId: ProviderInstanceId) =>
  bareHome(stateDir, instanceId, "antigravity");

/**
 * Both names come from the thread, so a resumed thread finds its own session and agent again. The
 * hash also keeps a workspace's `.agents/agents` from shadowing the agent by a known name.
 */
export const resolveAntigravityBareHome = Effect.fn("resolveAntigravityBareHome")(
  function* (input: {
    readonly stateDir: string;
    readonly instanceId: ProviderInstanceId;
    readonly threadId: ThreadId;
  }) {
    const digest = yield* Digest.Digest;
    const hash = yield* digest.digestHex(Digest.sha256, new TextEncoder().encode(input.threadId));
    return {
      profileDirectory: `${antigravityBareDirectory(input.stateDir, input.instanceId)}/thread-${hash}`,
      agentName: `t3-bare-${hash}`,
    } satisfies AntigravityBareHome;
  },
);

export function antigravityBareSupport(input: {
  readonly installed: boolean;
  readonly version: string | null | undefined;
  readonly platform: NodeJS.Platform;
  readonly authMethod: AntigravityAuthMethod;
}): BareSupport {
  const unsupported = (reason: string) => ({ supported: false as const, reason });
  if (!input.installed) return unsupported("Antigravity is not installed.");
  if (input.platform === "win32" && antigravityAuthUsesBrowser(input.authMethod)) {
    return unsupported(
      "Antigravity bare cannot share a Google sign-in on Windows without copying its token.",
    );
  }
  const release = BARE_LAUNCH_RELEASE.join(".");
  const version = parseAntigravityVersion(input.version);
  if (version === undefined) {
    return unsupported(
      `Antigravity bare needs agy ${release} or newer, and this agy's version is not known yet. Refresh the provider, then retry.`,
    );
  }
  return compareAntigravityVersions(version, BARE_LAUNCH_RELEASE) < 0
    ? unsupported(`Antigravity bare needs agy ${release} or newer; this is ${input.version}.`)
    : { supported: true };
}

const bareAgentFile = (name: string) => `---
name: ${name}
description: Bare launch
inheritCustomizations: false
excludeDefaultComponents: true
inheritMcp: false
mcpServers: []
tools: [${ANTIGRAVITY_BARE_TOOLS.join(", ")}]
---
.
`;

/** Prepares the bare home. `profileDirectory` is the instance's profile, which owns the sign-in. */
export const prepareAntigravityBareProfile = Effect.fn("prepareAntigravityBareProfile")(
  function* ({
    bare,
    ...input
  }: Parameters<typeof prepareAntigravityRuntimeProfile>[0] & {
    readonly bare: AntigravityBareHome;
  }) {
    const path = yield* Path.Path;
    if (!(yield* isAntigravityHelperProfileAvailable(bare.profileDirectory))) {
      return yield* new AcpTransportError({
        detail: "Antigravity bare requires a home free of hooks, plugins and MCP servers.",
        cause: undefined,
      });
    }
    const profile = yield* prepareAntigravityRuntimeProfile({
      ...input,
      profileDirectory: bare.profileDirectory,
    });
    // Windows needs a privilege to link files; a Google sign-in is refused there before launch.
    if (profile.platform !== "win32") {
      yield* linkAntigravityAuthFiles(
        path.join(path.resolve(input.profileDirectory), "antigravity-acp"),
        path.join(profile.geminiHome, "antigravity-acp"),
      );
    }
    yield* writeBareConfig(
      path.join(bare.profileDirectory, "config", "agents", `${bare.agentName}.md`),
      bareAgentFile(bare.agentName),
    );
    return profile;
  },
  Effect.catchTags({
    PlatformError: (cause) =>
      Effect.fail(
        new AcpTransportError({
          detail: "The Antigravity bare home could not be prepared.",
          cause,
        }),
      ),
  }),
);

/** `agy` only logs that it could not find an agent, then runs its default one with everything. */
export const requireAntigravityBareAgent = Effect.fn("requireAntigravityBareAgent")(
  function* (input: { readonly agentName: string; readonly logFile: string | undefined }) {
    const fileSystem = yield* FileSystem.FileSystem;
    const unreadable = (cause?: unknown) =>
      new AcpTransportError({
        detail: "Antigravity's log could not be read to confirm the bare agent, so bare stopped.",
        cause,
      });
    if (input.logFile === undefined) return yield* unreadable();
    const log = yield* fileSystem
      .readFileString(input.logFile)
      .pipe(Effect.mapError((cause) => unreadable(cause)));
    if (log.includes(`Agent "${input.agentName}" not found`)) {
      return yield* new AcpTransportError({
        detail: "Antigravity did not load the bare agent and fell back to its default one.",
        cause: undefined,
      });
    }
  },
);
