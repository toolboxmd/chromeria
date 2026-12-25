// oxlint-disable effecttsgo/node-builtin-import -- Playwright's launch callbacks are Promises.
import { type AgentScopeCommand, agentScopeLauncherScript } from "@t3tools/shared/AgentScope";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

/**
 * Playwright starts a path, not a command line, so a wrapped launch becomes a script.
 * Undefined when `wrap` left the executable as it was.
 */
export async function writeBrowserLauncher(
  executable: string,
  launch: AgentScopeCommand,
  directory: string,
) {
  if (launch.command === executable) return undefined;
  await NodeFSP.mkdir(directory, { recursive: true });
  const path = NodePath.join(directory, NodeCrypto.randomUUID());
  await NodeFSP.writeFile(path, agentScopeLauncherScript(launch), { mode: 0o700 });
  return { path, release: () => NodeFSP.rm(path, { force: true }) };
}
