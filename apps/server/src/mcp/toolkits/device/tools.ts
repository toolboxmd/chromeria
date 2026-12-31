import * as McpRouting from "../../McpRouting.ts";
import {
  DeviceCloseResult,
  DeviceToolCloseInput,
  DeviceToolError,
  DeviceToolListResult,
  DeviceToolOpenInput,
  DeviceToolOpenResult,
  DeviceToolScreenshotResult,
  DeviceToolTargetInput,
  DeviceCommandInput,
  DeviceCommandResult,
  DeviceCommandCatalog,
  DeviceCommandTarget,
  DeviceHostId,
  closedDeviceCommand,
} from "@t3tools/contracts/device";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ServerConfig from "../../../config.ts";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as DeviceService from "../../../device/DeviceService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../../project/ProjectService.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  DeviceService.DeviceService,
];

const DeviceToolFailure = Schema.Union([DeviceToolError, OrchestratorMcpFailure]);

const DeviceListTool = Tool.make("device_list", {
  description:
    "List iOS Simulators and Android Emulators on every device host, what each host can run, and what is open in this thread's Device panel. Call before `device_open` when you do not know a device id.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      hostId: Schema.optional(
        Schema.String.annotate({ description: "Limit to one device host. Defaults to all hosts." }),
      ),
    }),
  ),
  success: DeviceToolListResult,
  failure: DeviceToolFailure,
  dependencies,
})
  .annotate(Tool.Title, "List devices")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const DeviceOpenTool = Tool.make("device_open", {
  description:
    "Open a simulator or emulator for this thread and show its Device panel. Durable requests return an exact target for `device_execute`; call `device_commands` first for the destination's typed protocol and runtime prerequisites.",
  parameters: McpRouting.parameters(DeviceToolOpenInput),
  success: DeviceToolOpenResult,
  failure: DeviceToolFailure,
  dependencies: [
    ...dependencies,
    FileSystem.FileSystem,
    Path.Path,
    ServerConfig.ServerConfig,
    // The thread's project can name the Expo project a cloud device runs under.
    ProjectService.ProjectService,
  ],
})
  .annotate(Tool.Title, "Open device")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const DeviceScreenshotTool = Tool.make("device_screenshot", {
  description:
    "Get a PNG of an open device's screen. For typed taps and text, or a portable screenshot artifact, use `device_execute`.",
  parameters: McpRouting.parameters(DeviceToolTargetInput),
  success: DeviceToolScreenshotResult,
  failure: DeviceToolFailure,
  dependencies,
})
  .annotate(Tool.Title, "Screenshot device")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const DeviceCloseTool = Tool.make("device_close", {
  description:
    "Remove a device from this thread's Device panel. `shutdown=true` also turns it off.",
  parameters: McpRouting.parameters(DeviceToolCloseInput),
  success: DeviceCloseResult,
  failure: DeviceToolFailure,
  dependencies,
})
  .annotate(Tool.Title, "Close device")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const DeviceCommandsTool = Tool.make("device_commands", {
  description:
    "Discover app-owned typed command support and check the installed destination runtime without starting helpers or touching a device. An older peer without this tool cannot execute typed commands.",
  parameters: McpRouting.parameters(
    Schema.Struct({
      hostId: Schema.optional(DeviceHostId),
      target: Schema.optional(DeviceCommandTarget),
    }),
  ),
  success: DeviceCommandCatalog,
  failure: DeviceToolFailure,
  dependencies,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const DeviceExecuteTool = Tool.make("device_execute", {
  description:
    "Execute typed intent on the exact host/device/session returned by device_open. Snapshot refs belong to that session. Results contain bounded nodes, dispatch status or owned artifact references. Use the same clientRequestId for a retry; outcome_unknown never authorizes re-execution.",
  parameters: closedDeviceCommand(McpRouting.parameters(DeviceCommandInput).fields),
  success: DeviceCommandResult,
  failure: DeviceToolFailure,
  dependencies,
})
  .annotate(Tool.Readonly, false)
  .annotate(Tool.OpenWorld, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const DeviceStandardToolkit = Toolkit.make(
  DeviceListTool,
  DeviceOpenTool,
  DeviceCloseTool,
  DeviceCommandsTool,
  DeviceExecuteTool,
);

export const DeviceScreenshotToolkit = Toolkit.make(DeviceScreenshotTool);

export const DeviceToolkit = Toolkit.make(
  DeviceListTool,
  DeviceOpenTool,
  DeviceScreenshotTool,
  DeviceCloseTool,
  DeviceCommandsTool,
  DeviceExecuteTool,
);
