import { OrchestratorMcpFailure } from "@t3tools/contracts";
import {
  SEND_TO_USER_MAX_LENGTH,
  SEND_TO_USER_STATUS_KINDS,
  SEND_TO_USER_TOOL_NAME,
  STATUS_LINE_JOB_KINDS,
} from "@t3tools/shared/toolOutput";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const SendToUserStatusInput = Schema.Struct({
  kind: Schema.Literals(SEND_TO_USER_STATUS_KINDS).annotate({
    description: "Milestone kind: started, needs_you, failed, done, or changed.",
  }),
  job: Schema.optional(
    Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(2_048)).annotate({
      description:
        "Optional delegated task id, Run group id, linked pull request URL, or scheduled task id.",
    }),
  ),
});

const SendToUserStatusLineJob = Schema.Struct({
  kind: Schema.Literals(STATUS_LINE_JOB_KINDS),
  id: Schema.String,
});

const SendToUserStatusLine = Schema.Struct({
  kind: Schema.Literals(SEND_TO_USER_STATUS_KINDS),
  text: Schema.String,
  job: Schema.optional(SendToUserStatusLineJob),
});

// Claude 5.1+ returns text written before a tool call only as a short summary; tool input arrives intact.
// It affects only the caller's thread, so read-only sandboxes and plan mode may use it.
const SendToUserTool = Tool.make(SEND_TO_USER_TOOL_NAME, {
  description:
    "Show the user a Markdown message in this thread, exactly as written, before your turn ends. Use it for content the user must read in full mid-turn, such as a draft, a code block, or what a question you are about to ask refers to. Pass `status` to post one quiet status line (at most 140 characters) for a delegated job, pull request, or schedule/setting milestone instead of a message; never use it for routine coding steps. Don't repeat it in your reply.",
  parameters: Schema.Struct({
    message: Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(SEND_TO_USER_MAX_LENGTH),
    ).annotate({
      description:
        "Markdown shown verbatim (up to 4,000 chars), or one short plain-language line (up to 140 chars) when `status` is set.",
    }),
    status: Schema.optional(SendToUserStatusInput),
  }),
  success: Schema.Union([
    Schema.Struct({
      sentMessage: Schema.String,
      message: Schema.String,
    }),
    Schema.Struct({
      statusLine: SendToUserStatusLine,
      message: Schema.String,
    }),
  ]),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ScheduledTaskService.ScheduledTaskService,
  ],
})
  .annotate(Tool.Title, "Send a message to the user")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients)
  // Claude Code defers MCP tools behind ToolSearch; Anthropic says to declare this from the first request.
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true });

export const MessageToolkit = Toolkit.make(SendToUserTool);
