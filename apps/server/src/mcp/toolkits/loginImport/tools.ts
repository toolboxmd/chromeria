import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { PreviewAutomationError } from "@t3tools/contracts/previewAutomation";
import {
  PreviewLoginExportInput,
  PreviewLoginExportResult,
  PreviewLoginImportInput,
  PreviewLoginImportResult,
} from "@t3tools/contracts/previewLoginImport";
import * as Context from "effect/Context";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as BrowserLoginImport from "../../../preview/BrowserLoginImportService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  BrowserLoginImport.BrowserLoginImport,
];

/** Offered only to a linked environment's own requests; agents here never see it. */
const onlyLinkedPeers = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope =
    fiber && Context.getOrUndefined(fiber.context, McpInvocationContext.McpInvocationContext);
  return scope?.client?.linked === true;
};

const PreviewImportLoginTool = Tool.make("preview_import_login", {
  description:
    "Copy one site's login from another profile here or a linked environment sharing browser logins. Only after a page shows you are logged out, try once per task before preview_fill_credential. In `hosts`, list only hosts that site itself uses, such as admin.shopify.com; never add identity-provider hosts such as accounts.google.com, and Google sites cannot be copied. Then call preview_open with the returned profileId. If the page is still logged out, sign in with preview_fill_credential. Returns counts only, never cookie names or values.",
  parameters: PreviewLoginImportInput,
  success: PreviewLoginImportResult,
  failure: Schema.Union([PreviewAutomationError, OrchestratorMcpFailure]),
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Import a browser login")
  .annotate(Tool.OpenWorld, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const BrowserLoginExportTool = Tool.make("browser_login_export", {
  description:
    "Peer-only: one snapshot of a browser profile's cookies for the listed hosts, for preview_import_login in a linked environment.",
  parameters: PreviewLoginExportInput,
  success: PreviewLoginExportResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Export a browser login")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, onlyLinkedPeers);

export const LoginImportToolkit = Toolkit.make(PreviewImportLoginTool);
export const LoginExportToolkit = Toolkit.make(BrowserLoginExportTool);
