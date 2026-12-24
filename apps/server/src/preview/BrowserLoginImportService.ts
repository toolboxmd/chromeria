import type { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import type { PreviewAutomationUnavailableError } from "@t3tools/contracts/previewAutomation";
import type {
  PreviewLoginExportInput,
  PreviewLoginExportResult,
  PreviewLoginImportInput,
  PreviewLoginImportResult,
} from "@t3tools/contracts/previewLoginImport";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";

export const canExportBrowserLogin = (scope: McpInvocationContext.McpInvocationScope) => {
  const limits = McpInvocationContext.clientModeCeiling(scope.client);
  return (
    scope.client?.linked === true &&
    scope.peer !== undefined &&
    scope.thread === undefined &&
    limits.runtimeMode === "full-access" &&
    limits.interactionMode === "default"
  );
};

// The tag lives apart from its layer: the MCP tools need the tag, and the layer needs the tools.
/**
 * Copies one site's session between linked environments' server browsers on demand:
 * the destination pulls one bounded snapshot from the peer that shares its logins.
 */
export class BrowserLoginImport extends Context.Service<
  BrowserLoginImport,
  {
    readonly importLogin: (
      scope: McpInvocationContext.McpInvocationScope,
      input: PreviewLoginImportInput,
    ) => Effect.Effect<
      PreviewLoginImportResult,
      OrchestratorMcpFailure | PreviewAutomationUnavailableError
    >;
    readonly exportLogin: (
      scope: McpInvocationContext.McpInvocationScope,
      input: PreviewLoginExportInput,
    ) => Effect.Effect<PreviewLoginExportResult, OrchestratorMcpFailure>;
  }
>()("t3/preview/BrowserLoginImportService/BrowserLoginImport") {}
