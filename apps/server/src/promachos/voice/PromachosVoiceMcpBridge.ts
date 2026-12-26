import {
  type AuthEnvironmentScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
} from "@t3tools/contracts/auth";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import { managedCapabilityDenial } from "@t3tools/contracts/managedPolicy";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isRuntimeModeAbove } from "@t3tools/contracts/providerPolicy";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type * as McpSchema from "effect/ai/McpSchema";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../../mcp/McpInvocationContext.ts";
import * as McpToolExposure from "../../mcp/McpToolExposure.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../../serverSettings.ts";

export const MAX_VOICE_MCP_RESPONSE_BYTES = 8 * 1024;
const MAX_VOICE_MCP_SEARCH_RESULTS = 10;
const MAX_VOICE_MCP_SEARCH_BYTES = 8 * 1024;

const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

export interface PromachosVoiceMcpCaller {
  readonly threadId: ThreadId;
  readonly sessionId: string;
  readonly sessionScopes: ReadonlyArray<AuthEnvironmentScope>;
}

export interface PromachosVoiceMcpSearchEntry {
  readonly name: string;
  readonly description: string;
  readonly inputSchema?: unknown;
}

export interface PromachosVoiceMcpCallOutcome {
  readonly status: "completed" | "refused";
  readonly summary: string;
  readonly response: Readonly<Record<string, unknown>>;
}

export function voiceMcpToolExclusionReason(name: string): string | null {
  const normalized = name.trim();
  if (normalized.startsWith("preview_")) {
    return "Direct browser driving tools (preview_*) are excluded from voice. Delegate browser work via delegate_task with prismRole='computer-use'.";
  }
  if (normalized.startsWith("device_")) {
    return "Direct device simulator tools (device_*) are excluded from voice. Delegate device work via delegate_task with prismRole='computer-use'.";
  }
  if (normalized === "html_render" || normalized === "html_preview") {
    return "HTML rendering tools are excluded from voice. Delegate visual output work via delegate_task if needed.";
  }
  if (normalized === "t3_pending_request" || normalized.startsWith("t3_pending_request_")) {
    return "Pending request tools cannot be called through the MCP bridge over voice. Use get_status to inspect pending requests and answer_request for ordinary user_input_request questions only; approval_request cards must be tapped in chat.";
  }
  if (normalized === "request_secret") {
    return "Secret prompts cannot be invoked over voice.";
  }
  if (
    normalized === McpToolExposure.TOOL_SEARCH ||
    normalized === McpToolExposure.TOOL_CALL ||
    normalized === "t3_tool_search" ||
    normalized === "t3_tool_call"
  ) {
    return `Cannot invoke '${normalized}' recursively through the voice MCP bridge.`;
  }
  return null;
}

function isVoiceAllowedMcpTool(name: string): boolean {
  return voiceMcpToolExclusionReason(name) === null;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function utf8Bytes(value: unknown): number {
  try {
    return Buffer.byteLength(encodeUnknownJson(value), "utf8");
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

function fitSerializedResponse(
  build: (text: string, truncated: boolean) => Readonly<Record<string, unknown>>,
  rawText: string,
  maxBytes: number,
): { readonly response: Readonly<Record<string, unknown>>; readonly truncated: boolean } {
  const full = build(rawText, false);
  if (utf8Bytes(full) <= maxBytes) {
    return { response: full, truncated: false };
  }
  const suffix = "\n...[truncated]";
  let lo = 0;
  let hi = rawText.length;
  let best = "";
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    let sliceEnd = mid;
    if (
      sliceEnd > 0 &&
      sliceEnd < rawText.length &&
      rawText.charCodeAt(sliceEnd - 1) >= 0xd800 &&
      rawText.charCodeAt(sliceEnd - 1) <= 0xdbff
    ) {
      sliceEnd -= 1;
    }
    const candidateText = `${rawText.slice(0, sliceEnd)}${suffix}`;
    const candidate = build(candidateText, true);
    if (utf8Bytes(candidate) <= maxBytes) {
      best = candidateText;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  if (best.length === 0) {
    const emptyTruncated = build(suffix, true);
    if (utf8Bytes(emptyTruncated) <= maxBytes) {
      best = suffix;
    }
  }
  return { response: build(best, true), truncated: true };
}

/**
 * Guarantees that EVERY voice MCP response object (success, error, or refusal) serializes
 * to at most `maxBytes` UTF-8 bytes after JSON encoding.
 */
export function boundVoiceMcpResponse(
  response: Readonly<Record<string, unknown>>,
  maxBytes = MAX_VOICE_MCP_RESPONSE_BYTES,
): Readonly<Record<string, unknown>> {
  if (utf8Bytes(response) <= maxBytes) {
    return response;
  }

  const candidate: Record<string, unknown> = { ...response, truncated: true };
  if (typeof candidate.toolName === "string" && candidate.toolName.length > 200) {
    candidate.toolName = `${candidate.toolName.slice(0, 180)}...[truncated]`;
    if (utf8Bytes(candidate) <= maxBytes) {
      return candidate;
    }
  }

  for (const field of ["output", "message", "error"] as const) {
    if (typeof candidate[field] === "string") {
      const raw = candidate[field];
      const baseWithoutField: Record<string, unknown> = { ...candidate };
      delete baseWithoutField[field];
      if (utf8Bytes({ ...baseWithoutField, [field]: "" }) <= maxBytes) {
        return fitSerializedResponse(
          (text) => ({ ...baseWithoutField, [field]: text, truncated: true }),
          raw,
          maxBytes,
        ).response;
      }
    }
  }

  const minimal: Record<string, unknown> = {
    status: typeof response.status === "string" ? response.status : "error",
    ...(typeof response.reason === "string" ? { reason: response.reason } : {}),
    truncated: true,
    error: "Response truncated to fit voice MCP size limit.",
  };
  return utf8Bytes(minimal) <= maxBytes ? minimal : { status: "error", truncated: true };
}

function extractMcpText(result: McpSchema.CallToolResult): string {
  const parts: string[] = [];
  for (const item of result.content) {
    if (item.type === "text") {
      parts.push(item.text);
    }
  }
  if (parts.length > 0) {
    return parts.join("\n");
  }
  if (result.structuredContent !== undefined) {
    try {
      return encodeUnknownJson(result.structuredContent);
    } catch {
      return String(result.structuredContent);
    }
  }
  return "";
}

function formatBoundedMcpResult(
  toolName: string,
  result: McpSchema.CallToolResult,
  extraFields?: Readonly<Record<string, unknown>>,
): PromachosVoiceMcpCallOutcome {
  const isError = result.isError === true;
  if (!isError && result.structuredContent !== undefined) {
    const structuredRecord = asRecord(result.structuredContent);
    const candidatePayload: Record<string, unknown> = {
      status: "ok",
      ...extraFields,
      ...(structuredRecord !== null
        ? { result: structuredRecord }
        : { result: result.structuredContent }),
    };
    if (utf8Bytes(candidatePayload) <= MAX_VOICE_MCP_RESPONSE_BYTES) {
      return {
        status: "completed",
        summary: `Completed ${toolName}.`,
        response: candidatePayload,
      };
    }
  }

  const rawText = extractMcpText(result);
  if (isError) {
    const fitted = fitSerializedResponse(
      (text, truncated) => ({
        status: "error",
        error: text || `${toolName} failed.`,
        ...(truncated ? { truncated: true } : {}),
      }),
      rawText || `${toolName} failed.`,
      MAX_VOICE_MCP_RESPONSE_BYTES,
    );
    return {
      status: "refused",
      summary: `${toolName} returned an error.`,
      response: fitted.response,
    };
  }
  const fitted = fitSerializedResponse(
    (text, truncated) => ({
      status: "ok",
      ...extraFields,
      output: text,
      ...(truncated ? { truncated: true } : {}),
    }),
    rawText,
    MAX_VOICE_MCP_RESPONSE_BYTES,
  );
  return {
    status: "completed",
    summary: fitted.truncated ? `Completed ${toolName} (truncated).` : `Completed ${toolName}.`,
    response: fitted.response,
  };
}

function mapLegacyRoleToPrismRole(role: unknown): string {
  switch (role) {
    case "review":
      return "reviewer";
    case "research":
      return "researcher";
    case "design":
      return "designer";
    default:
      return "worker";
  }
}

function deriveDelegateTitle(task: string, explicitTitle: unknown): string {
  if (typeof explicitTitle === "string" && explicitTitle.trim().length > 0) {
    return explicitTitle.trim().slice(0, 80);
  }
  const firstLine = task
    .split(/\r?\n/u)
    .map((line) => line.trim())
    .find((line) => line.length > 0);
  if (!firstLine) return "Delegated voice task";
  return firstLine.length > 72 ? `${firstLine.slice(0, 69).trimEnd()}...` : firstLine;
}

const VOICE_MCP_CAPABILITIES: ReadonlySet<McpInvocationContext.McpCapability> = new Set([
  "orchestration",
  "worktree",
  "pull-requests",
  "issues",
]);

function scoreSearchTool(
  tool: { readonly name: string; readonly description?: string | undefined },
  terms: ReadonlyArray<string>,
): number {
  const name = tool.name.toLowerCase();
  const description = (tool.description ?? "").toLowerCase();
  let total = 0;
  for (const term of terms) {
    if (term === name) total += 100;
    else if (name.includes(term)) total += 3;
    else if (description.includes(term)) total += 1;
  }
  return total;
}

export class PromachosVoiceMcpBridge extends Context.Service<
  PromachosVoiceMcpBridge,
  {
    readonly searchTools: (
      caller: PromachosVoiceMcpCaller,
      query: string,
    ) => Effect.Effect<ReadonlyArray<PromachosVoiceMcpSearchEntry>>;
    readonly callTool: (
      caller: PromachosVoiceMcpCaller,
      name: string,
      args: Readonly<Record<string, unknown>>,
    ) => Effect.Effect<PromachosVoiceMcpCallOutcome>;
  }
>()("t3/promachos/voice/PromachosVoiceMcpBridge") {}

const make = Effect.gen(function* () {
  const executor = yield* McpHttpServer.InProcessMcpExecutor;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const serverEnv = yield* ServerEnvironment.ServerEnvironment;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const launchedRemoteTaskEnvs = new Map<string, string>();

  const recordLaunchedRemoteTask = (taskId: string, environmentId: string) => {
    if (launchedRemoteTaskEnvs.size >= 500) {
      const oldestKey = launchedRemoteTaskEnvs.keys().next().value;
      if (oldestKey !== undefined) {
        launchedRemoteTaskEnvs.delete(oldestKey);
      }
    }
    launchedRemoteTaskEnvs.set(taskId, environmentId);
  };

  const invokeInProcess = (
    name: string,
    args: Record<string, unknown>,
    scope: McpInvocationContext.McpInvocationScope,
  ) =>
    executor
      .callTool({
        name,
        arguments: args,
        scope,
      })
      .pipe(Effect.result);

  const buildBaseScope = Effect.fnUntraced(function* (
    caller: PromachosVoiceMcpCaller,
    thread: {
      readonly id: ThreadId;
      readonly archivedAt: unknown;
      readonly providerInstanceId: ProviderInstanceId;
      readonly runtimeMode: McpInvocationContext.ClientModes["runtimeMode"];
      readonly interactionMode: McpInvocationContext.ClientModes["interactionMode"];
    },
    activeRunProviderInstanceId: ProviderInstanceId | undefined,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const environmentId = yield* serverEnv.getEnvironmentId;
    const runtimeModeCeiling = serverSettings.managedPolicy?.limits?.maxRuntimeMode;
    const linksDisabled = managedCapabilityDenial(
      serverSettings.managedPolicy,
      "linkedEnvironments",
    );
    const hasOperate = caller.sessionScopes.includes(AuthOrchestrationOperateScope);
    const boundThread: McpInvocationContext.McpThreadCaller = {
      threadId: thread.id,
      providerSessionId: `promachos-voice:${caller.sessionId}`,
      providerInstanceId: activeRunProviderInstanceId ?? thread.providerInstanceId,
      voiceCall: true,
      voiceSessionId: caller.sessionId,
    };

    const rawScope: McpInvocationContext.McpInvocationScope = {
      environmentId,
      capabilities: VOICE_MCP_CAPABILITIES,
      issuedAt: nowMs,
      requestNamespace: `promachos-voice:${caller.threadId}`,
      thread: boundThread,
      client: hasOperate
        ? undefined
        : {
            sessionId: caller.sessionId,
            label: "Promachos Voice",
            access: "read-only",
          },
      linkedEnvironments: linksDisabled === undefined,
    };

    return McpInvocationContext.withRuntimeModeCeiling(rawScope, runtimeModeCeiling);
  });

  const searchTools: PromachosVoiceMcpBridge["Service"]["searchTools"] = (caller, query) =>
    Effect.sync(() => {
      if (!caller.sessionScopes.includes(AuthOrchestrationReadScope)) {
        return [];
      }
      const terms = query
        .toLowerCase()
        .split(/[^a-z0-9_]+/u)
        .filter(Boolean);
      if (terms.some((term) => term === "remind" || term === "reminder" || term === "reminders")) {
        terms.push("schedule_task");
      }

      const eligible = executor
        .listTools()
        .filter((tool) => isVoiceAllowedMcpTool(tool.name))
        .map((tool) => ({
          tool,
          score: terms.length === 0 ? 1 : scoreSearchTool(tool, terms),
        }))
        .filter((entry) => entry.score > 0)
        .toSorted((a, b) => b.score - a.score)
        .slice(0, MAX_VOICE_MCP_SEARCH_RESULTS)
        .map((entry) => entry.tool);

      const results: PromachosVoiceMcpSearchEntry[] = [];
      for (const tool of eligible) {
        const withSchema: PromachosVoiceMcpSearchEntry = {
          name: tool.name,
          description: tool.description,
          inputSchema: tool.inputSchema,
        };
        if (utf8Bytes({ tools: [...results, withSchema] }) <= MAX_VOICE_MCP_SEARCH_BYTES) {
          results.push(withSchema);
          continue;
        }
        const compact: PromachosVoiceMcpSearchEntry = {
          name: tool.name,
          description: tool.description,
        };
        if (utf8Bytes({ tools: [...results, compact] }) <= MAX_VOICE_MCP_SEARCH_BYTES) {
          results.push(compact);
          continue;
        }
        break;
      }
      return results;
    });

  const callToolUnbounded = Effect.fn("PromachosVoiceMcpBridge.callToolUnbounded")(function* (
    caller: PromachosVoiceMcpCaller,
    rawName: string,
    rawArgs: Readonly<Record<string, unknown>>,
  ): Effect.fn.Return<PromachosVoiceMcpCallOutcome> {
    const name = rawName.trim();
    if (name.length === 0) {
      return {
        status: "refused",
        summary: "Missing MCP tool name.",
        response: { status: "refused", error: "Tool name is required." },
      };
    }

    const exclusion = voiceMcpToolExclusionReason(name);
    if (exclusion !== null) {
      return {
        status: "refused",
        summary: `Tool ${name} is excluded from voice.`,
        response: {
          status: "refused",
          reason: "tool_excluded_from_voice",
          toolName: name,
          message: exclusion,
        },
      };
    }

    if (!caller.sessionScopes.includes(AuthOrchestrationReadScope)) {
      return {
        status: "refused",
        summary: `Session lacks required scope ${AuthOrchestrationReadScope}.`,
        response: {
          status: "refused",
          reason: "insufficient_scope",
          requiredScope: AuthOrchestrationReadScope,
          message: `This action requires the '${AuthOrchestrationReadScope}' permission scope.`,
        },
      };
    }

    const records = yield* projections
      .getThreadRecords(caller.threadId, ["runs"])
      .pipe(Effect.orElseSucceed(() => null));
    if (records === null || records.thread.deletedAt !== null) {
      return {
        status: "refused",
        summary: "Thread not found.",
        response: { status: "refused", reason: "thread_not_found", error: "Thread not found." },
      };
    }
    const thread = records.thread;
    if (thread.archivedAt !== null) {
      return {
        status: "refused",
        summary: "Thread is archived.",
        response: {
          status: "refused",
          reason: "thread_archived",
          error: "The bound voice thread is archived.",
        },
      };
    }
    const activeRun = records.runs.findLast(
      (run) => run.status === "running" || run.status === "waiting" || run.status === "preparing",
    );
    const baseScope = yield* buildBaseScope(caller, thread, activeRun?.providerInstanceId);
    const runtimeModeCeiling = baseScope.runtimeModeCeiling;
    const effectiveDefaultRuntimeMode =
      runtimeModeCeiling !== undefined && isRuntimeModeAbove(thread.runtimeMode, runtimeModeCeiling)
        ? runtimeModeCeiling
        : thread.runtimeMode;

    // Special handling for delegate_task: when the Promachos thread has an active run,
    // delegate directly as a child of that run; when idle (common during direct voice calls),
    // launch a visible Prism-routed thread via t3_thread_launch so delegation works seamlessly.
    if (name === "delegate_task") {
      if (!caller.sessionScopes.includes(AuthOrchestrationOperateScope)) {
        return {
          status: "refused",
          summary: `Session lacks required scope ${AuthOrchestrationOperateScope}.`,
          response: {
            status: "refused",
            reason: "insufficient_scope",
            requiredScope: AuthOrchestrationOperateScope,
            message: `Delegating work requires the '${AuthOrchestrationOperateScope}' permission scope.`,
          },
        };
      }
      const taskText = typeof rawArgs.task === "string" ? rawArgs.task.trim() : "";
      if (taskText.length === 0) {
        return {
          status: "refused",
          summary: "Missing task description for delegate_task.",
          response: { status: "refused", error: "task is required and must be non-empty." },
        };
      }

      if (activeRun !== undefined && thread.archivedAt === null) {
        const directResult = yield* invokeInProcess(name, { ...rawArgs }, baseScope);
        if (directResult._tag === "Success") {
          const text = extractMcpText(directResult.success);
          const isParentNotActive =
            directResult.success.isError === true && text.includes("parent_not_active");
          if (!isParentNotActive) {
            return formatBoundedMcpResult(name, directResult.success);
          }
        }
      }

      const target = asRecord(rawArgs.target);
      const remoteEnvId =
        typeof target?.environmentId === "string" && target.environmentId.trim().length > 0
          ? target.environmentId.trim()
          : typeof rawArgs.environmentId === "string" && rawArgs.environmentId.trim().length > 0
            ? rawArgs.environmentId.trim()
            : undefined;
      const targetProjectId =
        typeof target?.projectId === "string" && target.projectId.trim().length > 0
          ? target.projectId.trim()
          : typeof rawArgs.projectId === "string" && rawArgs.projectId.trim().length > 0
            ? rawArgs.projectId.trim()
            : undefined;
      const prismRole =
        typeof rawArgs.prismRole === "string" && rawArgs.prismRole.trim().length > 0
          ? rawArgs.prismRole.trim()
          : mapLegacyRoleToPrismRole(rawArgs.role);

      const launchArgs: Record<string, unknown> = {
        title: deriveDelegateTitle(taskText, rawArgs.title),
        message: taskText,
        prismRole,
        ...(remoteEnvId !== undefined ? { environmentId: remoteEnvId } : {}),
        ...(targetProjectId !== undefined
          ? { projectId: targetProjectId }
          : remoteEnvId === undefined
            ? { projectId: thread.projectId }
            : {}),
        ...(typeof rawArgs.lane === "string" ? { lane: rawArgs.lane } : {}),
        ...(rawArgs.workspaceStrategy !== undefined
          ? { workspaceStrategy: rawArgs.workspaceStrategy }
          : rawArgs.isolation === "worktree"
            ? { workspaceStrategy: { type: "worktree" } }
            : {}),
        ...(typeof rawArgs.runtimeMode === "string"
          ? { runtimeMode: rawArgs.runtimeMode }
          : { runtimeMode: effectiveDefaultRuntimeMode }),
        ...(typeof rawArgs.interactionMode === "string"
          ? { interactionMode: rawArgs.interactionMode }
          : { interactionMode: thread.interactionMode }),
        ...(rawArgs.purposeIntent !== undefined ? { purposeIntent: rawArgs.purposeIntent } : {}),
        ...(typeof rawArgs.clientRequestId === "string"
          ? { clientRequestId: rawArgs.clientRequestId }
          : {}),
      };
      if (typeof target?.model === "string" && typeof target?.providerInstanceId === "string") {
        launchArgs.modelSelection = {
          instanceId: target.providerInstanceId,
          model: target.model,
          ...(target.options !== undefined ? { options: target.options } : {}),
        };
      }

      const launchResult = yield* invokeInProcess("t3_thread_launch", launchArgs, baseScope);
      if (launchResult._tag === "Failure") {
        return {
          status: "refused",
          summary: "delegate_task failed.",
          response: {
            status: "error",
            error: launchResult.failure.message,
          },
        };
      }
      const launchedRecord = asRecord(launchResult.success.structuredContent);
      const launchedThreadId =
        typeof launchedRecord?.threadId === "string" ? launchedRecord.threadId : undefined;
      const resolvedRemoteEnvId =
        remoteEnvId ??
        (typeof launchedRecord?.environmentId === "string" &&
        launchedRecord.environmentId.trim().length > 0 &&
        launchedRecord.environmentId.trim() !== baseScope.environmentId
          ? launchedRecord.environmentId.trim()
          : undefined);
      if (launchedThreadId !== undefined && resolvedRemoteEnvId !== undefined) {
        recordLaunchedRemoteTask(launchedThreadId, resolvedRemoteEnvId);
      }
      return formatBoundedMcpResult(
        "delegate_task",
        launchResult.success,
        launchedThreadId === undefined
          ? {
              delegatedVia: "t3_thread_launch",
              ...(resolvedRemoteEnvId !== undefined ? { environmentId: resolvedRemoteEnvId } : {}),
            }
          : {
              delegatedVia: "t3_thread_launch",
              taskId: launchedThreadId,
              childThreadId: launchedThreadId,
              ...(resolvedRemoteEnvId !== undefined ? { environmentId: resolvedRemoteEnvId } : {}),
            },
      );
    }

    // task_status: support both active-run child taskIds and voice-launched threadIds (local or remote).
    if (name === "task_status") {
      const taskId = typeof rawArgs.taskId === "string" ? rawArgs.taskId.trim() : "";
      if (taskId.length === 0) {
        return {
          status: "refused",
          summary: "Missing taskId for task_status.",
          response: { status: "refused", error: "taskId is required." },
        };
      }
      const explicitEnvId =
        typeof rawArgs.environmentId === "string" && rawArgs.environmentId.trim().length > 0
          ? rawArgs.environmentId.trim()
          : undefined;
      const recordedRemoteEnvId = launchedRemoteTaskEnvs.get(taskId);
      const targetEnvId = explicitEnvId ?? recordedRemoteEnvId;

      if (
        recordedRemoteEnvId === undefined &&
        activeRun !== undefined &&
        thread.archivedAt === null
      ) {
        const directStatus = yield* invokeInProcess(
          "task_status",
          {
            taskId,
            ...(explicitEnvId !== undefined ? { environmentId: explicitEnvId } : {}),
          },
          baseScope,
        );
        if (directStatus._tag === "Success" && directStatus.success.isError !== true) {
          return formatBoundedMcpResult("task_status", directStatus.success);
        }
      }
      const readFallback = yield* invokeInProcess(
        "t3_thread_read",
        {
          threadId: taskId,
          limit: 10,
          ...(targetEnvId !== undefined ? { environmentId: targetEnvId } : {}),
        },
        baseScope,
      );
      if (readFallback._tag === "Failure") {
        return {
          status: "refused",
          summary: "task_status failed.",
          response: { status: "error", error: readFallback.failure.message },
        };
      }
      return formatBoundedMcpResult(
        "task_status",
        readFallback.success,
        targetEnvId !== undefined ? { environmentId: targetEnvId } : undefined,
      );
    }

    const registered = executor.listTools().some((tool) => tool.name === name);
    if (!registered) {
      return {
        status: "refused",
        summary: `MCP tool ${name} is not available.`,
        response: {
          status: "refused",
          reason: "tool_not_found",
          toolName: name,
          error: `Chromeria MCP tool '${name}' was not found. Use t3_tool_search to discover available tool names.`,
        },
      };
    }

    const result = yield* invokeInProcess(name, { ...rawArgs }, baseScope);
    if (result._tag === "Failure") {
      return {
        status: "refused",
        summary: `${name} failed.`,
        response: {
          status: "error",
          error: result.failure.message,
        },
      };
    }
    return formatBoundedMcpResult(name, result.success);
  });

  const callTool: PromachosVoiceMcpBridge["Service"]["callTool"] = Effect.fn(
    "PromachosVoiceMcpBridge.callTool",
  )(function* (caller, rawName, rawArgs) {
    const outcome = yield* callToolUnbounded(caller, rawName, rawArgs);
    return {
      ...outcome,
      response: boundVoiceMcpResponse(outcome.response),
    };
  });

  return PromachosVoiceMcpBridge.of({
    searchTools,
    callTool,
  });
});

export const layer = Layer.effect(PromachosVoiceMcpBridge, make);
