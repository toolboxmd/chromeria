import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ThreadMcpServers } from "@t3tools/contracts/threadTools";
import * as Schema from "effect/Schema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import * as Threads from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpRouting from "../../McpRouting.ts";

export const ThreadMcpToolkit = Toolkit.make(
  Tool.make("t3_thread_mcp_configure", {
    description:
      "Replace one idle restricted thread's private MCP configuration; servers:{} removes its attachments. Keeps its allowlist. Revoke old credentials at their issuer separately.",
    parameters: McpRouting.parameters(
      Schema.Struct({ threadId: ThreadId, servers: ThreadMcpServers }),
    ),
    success: Schema.Struct({ sequence: Schema.Number }),
    failure: OrchestratorMcpFailure,
    failureMode: "return" as const,
    dependencies: [
      ThreadLaunch.ThreadLaunchService,
      Invocation.McpInvocationContext,
      Threads.ThreadManagementService,
    ],
  }).annotate(Tool.Destructive, true),
);
