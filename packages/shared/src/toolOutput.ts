import {
  DeviceViewerResource,
  PreviewViewerResource,
  PeerAttachmentAssetResource,
  NativeBrowserDownloadAssetResource,
  isProviderSendTurnSupportedImageMimeType,
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
} from "@t3tools/contracts";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";

import {
  HTML_RENDER_TOOL_NAME,
  readHtmlRenderReference,
  type HtmlRenderReference,
} from "./htmlRender.ts";
import {
  claudeMcpToolName,
  MCP_APP_OUTPUT_KEY,
  readMcpAppReference,
  type McpAppReference,
} from "./mcpApp.ts";
import { resolveT3McpToolId } from "./t3McpToolPresentation.ts";

export const SEND_TO_USER_TOOL_NAME = "send_to_user";
// 4,000 UTF-16 units stay inside MAX_PARSED_BYTES even as 3-byte characters.
export const SEND_TO_USER_MAX_LENGTH = 4_000;
export const SEND_TO_USER_STATUS_MAX_LENGTH = 140;
// Single round-trip bound shared by send_to_user validation and compaction: stays well under
// MAX_PARSED_BYTES (16 KiB) even with 3-byte UTF-8 characters and JSON escaping. Longer ids
// (for example a 256-char multibyte clientRequestId paired with a long legacy thread id) are
// rejected before acknowledgment so the caller can post the status without `job`.
export const SEND_TO_USER_STATUS_JOB_MAX_LENGTH = 4_096;

export const SEND_TO_USER_STATUS_KINDS = [
  "started",
  "needs_you",
  "failed",
  "done",
  "changed",
] as const;
export type StatusLineKind = (typeof SEND_TO_USER_STATUS_KINDS)[number];

export const STATUS_LINE_JOB_KINDS = [
  "delegated_task",
  "run_group",
  "pull_request",
  "scheduled_task",
] as const;
export type StatusLineJobKind = (typeof STATUS_LINE_JOB_KINDS)[number];

export interface StatusLineJob {
  readonly kind: StatusLineJobKind;
  readonly id: string;
}

export interface StatusLine {
  readonly kind: StatusLineKind;
  readonly text: string;
  readonly job?: StatusLineJob;
}

const MAX_PARSED_BYTES = 16_384;
const MAX_METADATA_BYTES = 8_192;
const MAX_RESOURCE_METADATA_BYTES = 16_384;
const MAX_ID_LENGTH = 256;
const MAX_THREADS = 100;
const MAX_PULL_REQUEST_ITEMS = 100;
const MAX_RESOURCES = 32;
const ToolResource = Schema.Union([
  DeviceViewerResource,
  PreviewViewerResource,
  PeerAttachmentAssetResource,
  NativeBrowserDownloadAssetResource,
]);
export type ToolResource = typeof ToolResource.Type;
const decodeToolResource = Schema.decodeUnknownOption(ToolResource);
const MAX_CONTENT_BLOCKS = 32;
const MAX_ENVELOPE_DEPTH = 4;
const MAX_ENVELOPE_NODES = 128;
const MAX_RESOURCE_NODES = 128;
const encoder = new TextEncoder();
// Antigravity's terminal tool prefixes an `acp-mcp-call` result's stdout with timestamps and exit status.
const TERMINAL_OUTPUT_MARKER = "\nCommand output:\n";

interface ResultReadBudget {
  remainingBytes: number;
  remainingNodes: number;
  exceeded: boolean;
}

interface ResultEnvelope {
  data?: Record<PropertyKey, unknown>;
  failed: boolean;
}

interface CompactToolOutput {
  isError?: true;
  resources?: ToolResource[];
  threadId?: string;
  messageId?: string;
  taskId?: string;
  scheduledTaskId?: string;
  status?: "rolled_back";
  htmlRender?: HtmlRenderReference;
  [MCP_APP_OUTPUT_KEY]?: McpAppReference;
  thread?: { threadId: string; title?: string; link?: string };
  threads?: Array<{ threadId?: string; status?: "rolled_back" }>;
  linkedCount?: number;
  unlinkedCount?: number;
  created?: boolean;
  state?: "open" | "closed" | "merged";
  guides?: Array<{ outcome: "started" | "running" | "failed" }>;
  checks?: Array<{ rerun: boolean }>;
  sentMessage?: string;
  statusLine?: StatusLine;
}

function readResult(value: unknown, budget: ResultReadBudget, depth = 0): ResultEnvelope {
  if (depth > MAX_ENVELOPE_DEPTH || budget.remainingNodes-- <= 0) {
    budget.exceeded = true;
    return { failed: false };
  }
  if (typeof value === "string") {
    if (value.length > budget.remainingBytes) {
      budget.exceeded = true;
      return { failed: false };
    }
    const bytes = encoder.encode(value).byteLength;
    if (bytes > budget.remainingBytes) {
      budget.exceeded = true;
      return { failed: false };
    }
    budget.remainingBytes -= bytes;
    try {
      return readResult(JSON.parse(value), budget, depth + 1);
    } catch {
      return { failed: false };
    }
  }
  if (Array.isArray(value)) {
    if (value.length > MAX_CONTENT_BLOCKS) {
      budget.exceeded = true;
      return { failed: false };
    }
    let data: ResultEnvelope["data"];
    let failed = false;
    for (const block of value) {
      const text = Predicate.isObject(block) ? block.text : undefined;
      const result = readResult(
        Predicate.isObject(text) ? (text.text ?? text) : text,
        budget,
        depth + 1,
      );
      data ??= result.data;
      failed ||= result.failed;
      if (budget.exceeded) break;
    }
    return { ...(data === undefined ? {} : { data }), failed };
  }
  if (!Predicate.isObject(value)) return { failed: false };
  const failed =
    value.isError === true ||
    value.is_error === true ||
    value._tag === "OrchestratorMcpFailure" ||
    value.error != null;
  const terminal = typeof value.output === "string" ? value.output : "";
  const marker = terminal.indexOf(TERMINAL_OUTPUT_MARKER);
  const content =
    value.structuredContent ??
    value.content ??
    (marker === -1 ? undefined : terminal.slice(marker + TERMINAL_OUTPUT_MARKER.length));
  if (content !== undefined) {
    const nested = readResult(content, budget, depth + 1);
    return { ...nested, failed: failed || nested.failed };
  }
  return { data: value, failed };
}

function boundedId(value: unknown): string | undefined {
  if (typeof value !== "string" || value.length > MAX_ID_LENGTH || value.trim() === "") {
    return undefined;
  }
  return Array.from(value).join("");
}

function isStatusLineKind(value: unknown): value is StatusLineKind {
  return (
    typeof value === "string" &&
    (SEND_TO_USER_STATUS_KINDS as ReadonlyArray<string>).includes(value)
  );
}

function isStatusLineJobKind(value: unknown): value is StatusLineJobKind {
  return (
    typeof value === "string" && (STATUS_LINE_JOB_KINDS as ReadonlyArray<string>).includes(value)
  );
}

function readStatusLineJob(value: unknown): StatusLineJob | undefined {
  if (!Predicate.isObject(value) || !isStatusLineJobKind(value.kind)) return undefined;
  if (
    typeof value.id !== "string" ||
    value.id.length > SEND_TO_USER_STATUS_JOB_MAX_LENGTH ||
    value.id.trim() === ""
  ) {
    return undefined;
  }
  return { kind: value.kind, id: Array.from(value.id).join("") };
}

function readStatusLine(value: unknown): StatusLine | undefined {
  if (!Predicate.isObject(value) || !isStatusLineKind(value.kind)) return undefined;
  if (
    typeof value.text !== "string" ||
    value.text.trim() === "" ||
    value.text.length > SEND_TO_USER_STATUS_MAX_LENGTH
  ) {
    return undefined;
  }
  if (value.job === undefined) {
    return { kind: value.kind, text: value.text };
  }
  const job = readStatusLineJob(value.job);
  return job === undefined ? undefined : { kind: value.kind, text: value.text, job };
}

// All or nothing: a partial list would make the summary report wrong counts.
function readEntries<T>(
  value: unknown,
  read: (entry: { readonly [key: string]: unknown }) => T | undefined,
): T[] | undefined {
  if (!Array.isArray(value) || value.length > MAX_PULL_REQUEST_ITEMS) return undefined;
  const entries: T[] = [];
  for (const entry of value) {
    const compact = Predicate.isObject(entry) ? read(entry) : undefined;
    if (compact === undefined) return undefined;
    entries.push(compact);
  }
  return entries;
}

// Bound only the candidate metadata, never walk arbitrary response bodies. This
// also bounds structured objects before a schema decoder sees their contents.
function boundedResourceValue(
  value: unknown,
  budget: Pick<ResultReadBudget, "remainingBytes" | "remainingNodes">,
  depth = 0,
): boolean {
  if (depth > MAX_ENVELOPE_DEPTH || --budget.remainingNodes < 0) return false;
  if (typeof value === "string") {
    if (value.length > budget.remainingBytes) return false;
    budget.remainingBytes -= encoder.encode(value).byteLength;
    return budget.remainingBytes >= 0;
  }
  if (typeof value === "number") return Number.isFinite(value);
  if (value === null || typeof value === "boolean") return true;
  if (!Predicate.isObject(value)) return false;
  let count = 0;
  for (const key in value) {
    if (!Object.hasOwn(value, key)) continue;
    if (
      ++count > MAX_RESOURCES ||
      !boundedResourceValue(key, budget, depth + 1) ||
      !boundedResourceValue(value[key], budget, depth + 1)
    )
      return false;
  }
  return true;
}

function readResources(data: Record<PropertyKey, unknown>) {
  const candidates: unknown[] = [];
  if (data.resource !== undefined) candidates.push(data.resource);
  if (data.resources !== undefined) {
    if (!Array.isArray(data.resources) || data.resources.length > MAX_RESOURCES) return undefined;
    candidates.push(...data.resources);
  }
  for (const key of ["tabs", "results", "downloads"] as const) {
    const entries = data[key];
    if (entries === undefined) continue;
    if (!Array.isArray(entries) || entries.length > MAX_RESOURCES) return undefined;
    for (const entry of entries) {
      if (!Predicate.isObject(entry)) continue;
      if (entry.resource !== undefined) candidates.push(entry.resource);
      if (key === "results" && entry.resources !== undefined) {
        if (!Array.isArray(entry.resources) || entry.resources.length > MAX_RESOURCES)
          return undefined;
        candidates.push(...entry.resources);
      }
    }
  }
  if (candidates.length === 0 || candidates.length > MAX_RESOURCES) return undefined;
  const resources: ToolResource[] = [];
  const seen = new Set<string>();
  // Envelope parsing and candidate validation bound different work. Give each
  // candidate its own node allowance, while sharing a byte ceiling across the
  // at most MAX_RESOURCES candidates, including duplicates.
  const budget = { remainingBytes: MAX_PARSED_BYTES, remainingNodes: MAX_RESOURCE_NODES };
  for (const candidate of candidates) {
    budget.remainingNodes = MAX_RESOURCE_NODES;
    if (!boundedResourceValue(candidate, budget)) return undefined;
    const decoded = decodeToolResource(candidate);
    if (Option.isNone(decoded)) return undefined;
    const identity = JSON.stringify(decoded.value);
    if (!seen.has(identity)) resources.push(decoded.value);
    seen.add(identity);
  }
  return resources;
}

/** Keeps bounded public identities and failure metadata, never private result bodies. */
export function compactDynamicToolOutput(
  value: unknown,
  toolName?: string | null,
): CompactToolOutput | undefined {
  const resolvedTool = resolveT3McpToolId(toolName);
  const readsThread = resolvedTool === "t3_thread_read";
  const isSendToUser = resolvedTool === SEND_TO_USER_TOOL_NAME;
  const budget: ResultReadBudget = {
    // Thread-read pages and send_to_user status lines with long schedule ids can exceed the generic envelope budget.
    remainingBytes: readsThread || isSendToUser ? 128 * 1024 : MAX_PARSED_BYTES,
    remainingNodes: MAX_ENVELOPE_NODES,
    exceeded: false,
  };
  const result = readResult(value, budget);
  const output: CompactToolOutput = result.failed ? { isError: true } : {};
  const data = budget.exceeded ? undefined : result.data;
  if (data !== undefined) {
    if (!result.failed) {
      const resources = readResources(data);
      if (resources !== undefined) output.resources = resources;
    }
    for (const key of ["threadId", "messageId", "taskId", "scheduledTaskId"] as const) {
      const id = boundedId(data[key]);
      if (id !== undefined) output[key] = id;
    }
    if (data.status === "rolled_back") output.status = "rolled_back";
    for (const key of ["linkedCount", "unlinkedCount"] as const) {
      const count = data[key];
      if (typeof count === "number" && Number.isSafeInteger(count)) output[key] = count;
    }
    if (typeof data.created === "boolean") output.created = data.created;
    if (data.state === "open" || data.state === "closed" || data.state === "merged") {
      output.state = data.state;
    }
    const guides = readEntries(data.guides, (entry) =>
      entry.outcome === "started" || entry.outcome === "running" || entry.outcome === "failed"
        ? ({ outcome: entry.outcome } as const)
        : undefined,
    );
    if (guides !== undefined) output.guides = guides;
    const checks = readEntries(data.checks, (entry) =>
      typeof entry.rerun === "boolean" ? { rerun: entry.rerun } : undefined,
    );
    if (checks !== undefined) output.checks = checks;
    if (
      typeof data.sentMessage === "string" &&
      data.sentMessage.trim() !== "" &&
      data.sentMessage.length <= SEND_TO_USER_MAX_LENGTH
    ) {
      output.sentMessage = data.sentMessage;
    }
    if (toolName == null || isSendToUser) {
      const statusLine = readStatusLine(data.statusLine);
      if (statusLine !== undefined) output.statusLine = statusLine;
    }
    const htmlRender = readHtmlRenderReference(data.htmlRender);
    if (htmlRender !== undefined) output.htmlRender = htmlRender;
    const mcpApp = readMcpAppReference(data[MCP_APP_OUTPUT_KEY]);
    if (mcpApp !== undefined) output[MCP_APP_OUTPUT_KEY] = mcpApp;
    const thread = Predicate.isObject(data.thread) ? data.thread : undefined;
    const nestedThreadId = boundedId(thread?.threadId);
    if (nestedThreadId !== undefined) {
      output.thread = { threadId: nestedThreadId };
      if (readsThread && !result.failed && thread !== undefined) {
        const title = typeof thread.title === "string" ? thread.title.trim() : "";
        if (title.length > 0 && title.length <= 1024) output.thread.title = title;
        if (typeof thread.link === "string" && thread.link.length <= 2048) {
          output.thread.link = thread.link;
        }
      }
    }

    if (Array.isArray(data.threads)) {
      let complete = data.threads.length <= MAX_THREADS;
      const threads: NonNullable<CompactToolOutput["threads"]> = [];
      if (complete) {
        for (const entry of data.threads) {
          if (!Predicate.isObject(entry)) {
            complete = false;
            break;
          }
          const threadId = boundedId(entry.threadId);
          const rolledBack = entry.status === "rolled_back";
          if (threadId === undefined && !rolledBack) {
            complete = false;
            break;
          }
          threads.push({
            ...(threadId === undefined ? {} : { threadId }),
            ...(rolledBack ? { status: "rolled_back" as const } : {}),
          });
        }
      }
      if (complete) output.threads = threads;
      else {
        // Partial batches or top-level ids make the summary parser report a false creation count.
        delete output.threadId;
        delete output.status;
      }
    }
  }
  // `sentMessage` and `statusLine` carry their own length bounds; the rest is metadata.
  const oversized = () =>
    encoder.encode(JSON.stringify({ ...output, sentMessage: undefined, statusLine: undefined }))
      .byteLength >
    (output.resources === undefined ? MAX_METADATA_BYTES : MAX_RESOURCE_METADATA_BYTES);
  if (oversized()) {
    delete output.threads;
    delete output.threadId;
    delete output.status;
    delete output.guides;
    delete output.checks;
  }
  const app = output[MCP_APP_OUTPUT_KEY];
  if (app?.csp !== undefined && oversized()) {
    const { csp: _csp, ...rest } = app;
    output[MCP_APP_OUTPUT_KEY] = rest;
  }
  if (oversized()) delete output[MCP_APP_OUTPUT_KEY];
  if (readsThread && output.thread && oversized()) {
    output.thread = { threadId: output.thread.threadId };
  }
  if (oversized()) delete output.resources;
  // Retained metadata is bounded even when a structured object bypassed JSON parsing.
  if (oversized()) return result.failed ? { isError: true } : undefined;
  return Object.keys(output).length === 0 ? undefined : output;
}

// OpenCode 2 Code Mode reports a script's nested T3 tool calls as one item with the script's result.
const OPENCODE_CODE_MODE_TOOL_NAME = "execute";

/**
 * Whether a saved browser tab can still open, judged in its owning thread by local receive order.
 * A list received after the tab, from another epoch, means its run ended. A list from before it
 * cannot tell: ask for a newer list and keep showing. Elsewhere, or without a list, show.
 */
export function savedBrowserTabState(
  resource: ToolResource,
  /** The owning thread's list sequence when this client first saw the tab there. */
  seenAtListSeq: number,
  owner: {
    readonly environmentId: string;
    readonly threadId: string;
    readonly serverEpoch: string | null;
    /** Increases with every list this client receives; 0 before the first. */
    readonly listSeq: number;
  },
): "shown" | "hidden" | "unconfirmed" {
  if (!isSavedBrowserTabOf(resource, owner) || owner.serverEpoch === null) return "shown";
  if (resource.serverEpoch === owner.serverEpoch) return "shown";
  return owner.listSeq > seenAtListSeq ? "hidden" : "unconfirmed";
}

type SavedBrowserTabOwner = Parameters<typeof savedBrowserTabState>[2];

/**
 * Judges a client's saved browser tabs across renders. First sight is recorded only in the tab's
 * owning thread, against that thread's list; a tab shown anywhere else is never hidden.
 */
type SavedBrowserThread = { readonly environmentId: string; readonly threadId: string };

interface SavedBrowserThreadMemory {
  /** Committed components rendering this thread's tabs; at zero the memory is released. */
  retainers: number;
  readonly seenAtListSeq: Map<string, number>;
  refreshedAtListSeq: number | null;
}

const savedBrowserThreadKey = (thread: SavedBrowserThread) =>
  JSON.stringify([thread.environmentId, thread.threadId]);

/** Only a settled list of the owning thread orders anything; sequence 0 means none, or disabled. */
const isOrderedBy = (resource: ToolResource, owner: SavedBrowserTabOwner) =>
  isSavedBrowserTabOf(resource, owner) && owner.listSeq !== 0;

/**
 * Judges a client's saved browser tabs per owning thread. Rendering only reads (`judge`); the
 * commit writes (`retain`, then `record`), so a render React abandons leaves nothing behind. A tab
 * shown outside its owning thread, or before a settled list, is never hidden.
 */
export function createSavedBrowserTabJudge() {
  const threads = new Map<string, SavedBrowserThreadMemory>();
  return {
    /** Safe in render. A tab not recorded yet counts as first read at this list. */
    judge(resources: ReadonlyArray<ToolResource>, owner: SavedBrowserTabOwner) {
      const seen = threads.get(savedBrowserThreadKey(owner))?.seenAtListSeq;
      const judged = resources.map((resource) => {
        if (!isOrderedBy(resource, owner)) return { resource, state: "shown" as const };
        const at = seen?.get(JSON.stringify(resource)) ?? owner.listSeq;
        return { resource, state: savedBrowserTabState(resource, at, owner) };
      });
      return {
        shown: judged.filter((entry) => entry.state !== "hidden").map((entry) => entry.resource),
        /** The owner's list sequence while a tab waits for a newer list, otherwise null. */
        unconfirmedAtListSeq: judged.some((entry) => entry.state === "unconfirmed")
          ? owner.listSeq
          : null,
      };
    },
    /** Commit phase: keeps a thread's memory while a component renders it; returns its release. */
    retain(thread: SavedBrowserThread): () => void {
      const key = savedBrowserThreadKey(thread);
      let entry = threads.get(key);
      if (entry === undefined) {
        entry = { retainers: 0, seenAtListSeq: new Map(), refreshedAtListSeq: null };
        threads.set(key, entry);
      }
      const retained = entry;
      retained.retainers += 1;
      return () => {
        retained.retainers -= 1;
        // After the commit: an effect replay or a row replacing this one retains it again first.
        queueMicrotask(() => {
          if (retained.retainers === 0 && threads.get(key) === retained) threads.delete(key);
        });
      };
    },
    /** Commit phase, after `retain`: records the first read of each tab at the owner's list. */
    record(resources: ReadonlyArray<ToolResource>, owner: SavedBrowserTabOwner): void {
      const entry = threads.get(savedBrowserThreadKey(owner));
      if (entry === undefined) return;
      for (const resource of resources) {
        if (!isOrderedBy(resource, owner)) continue;
        const key = JSON.stringify(resource);
        if (!entry.seenAtListSeq.has(key)) entry.seenAtListSeq.set(key, owner.listSeq);
      }
    },
    /** True once per retained thread and list, so every row waiting on it shares one refresh. */
    claimRefresh(thread: SavedBrowserThread, listSeq: number): boolean {
      const entry = threads.get(savedBrowserThreadKey(thread));
      if (entry === undefined || entry.refreshedAtListSeq === listSeq) return false;
      entry.refreshedAtListSeq = listSeq;
      return true;
    },
  };
}

/** A preview resource for a tab of exactly this environment and thread. */
function isSavedBrowserTabOf(
  resource: ToolResource,
  thread: { readonly environmentId: string; readonly threadId: string },
): resource is PreviewViewerResource {
  return (
    !("_tag" in resource) &&
    resource.type === "preview" &&
    resource.environmentId === thread.environmentId &&
    resource.threadId === thread.threadId
  );
}

/** Navigation metadata only; opening any resource still requires server admission. */
export function resourcesFromToolItem(item: {
  readonly output?: unknown;
  readonly status?: string;
}): ReadonlyArray<ToolResource> {
  if (item.status === "failed" || item.status === "cancelled") return [];
  return compactDynamicToolOutput(item.output)?.resources ?? [];
}

/** The page a completed `html_render` tool call published, if this item is one. */
export function htmlRenderFromToolItem(item: {
  readonly toolName: string | null | undefined;
  readonly output?: unknown;
}): HtmlRenderReference | undefined {
  if (
    item.toolName !== OPENCODE_CODE_MODE_TOOL_NAME &&
    resolveT3McpToolId(item.toolName) !== HTML_RENDER_TOOL_NAME
  ) {
    return undefined;
  }
  const output = compactDynamicToolOutput(item.output);
  return output?.isError ? undefined : output?.htmlRender;
}

/** The text `send_to_user` showed the user, which clients render as the agent's own words. */
export function sentMessageFromToolItem(item: {
  readonly toolName: string | null | undefined;
  readonly output?: unknown;
}): string | undefined {
  if (
    item.toolName !== OPENCODE_CODE_MODE_TOOL_NAME &&
    resolveT3McpToolId(item.toolName) !== SEND_TO_USER_TOOL_NAME
  ) {
    return undefined;
  }
  const output = compactDynamicToolOutput(item.output);
  return output?.isError ? undefined : output?.sentMessage;
}

/** The status line `send_to_user` posted with `status`, shown as one quiet line in Promachos mode. */
export function statusLineFromToolItem(item: {
  readonly toolName: string | null | undefined;
  readonly output?: unknown;
}): StatusLine | undefined {
  if (resolveT3McpToolId(item.toolName) !== SEND_TO_USER_TOOL_NAME) {
    return undefined;
  }
  const output = compactDynamicToolOutput(item.output, SEND_TO_USER_TOOL_NAME);
  return output?.isError ? undefined : output?.statusLine;
}

/** The thread-owned file `preview_recording_stop` stored for the agent. */
export function previewRecordingIdFromToolItem(item: {
  readonly toolName: string | null | undefined;
  readonly output?: unknown;
}): string | undefined {
  if (resolveT3McpToolId(item.toolName) !== "preview_recording_stop") return undefined;
  const budget: ResultReadBudget = {
    remainingBytes: MAX_PARSED_BYTES,
    remainingNodes: MAX_ENVELOPE_NODES,
    exceeded: false,
  };
  const result = readResult(item.output, budget);
  return result.failed || budget.exceeded ? undefined : boundedId(result.data?.id);
}

/**
 * Compact structured result a T3 MCP tool carries on its turn item.
 * Preserves every metadata field clients, summaries, and attachment retention read.
 */
export function compactT3McpToolOutput(
  toolName: string | null | undefined,
  value: unknown,
): Record<string, unknown> | undefined {
  const resolved = resolveT3McpToolId(toolName);
  if (resolved === null) return undefined;
  const compact = compactDynamicToolOutput(value, resolved);
  if (resolved === "preview_recording_stop" && !compact?.isError) {
    const recordingId = previewRecordingIdFromToolItem({ toolName: resolved, output: value });
    if (recordingId !== undefined) {
      return { ...compact, id: recordingId };
    }
  }
  return compact === undefined ? undefined : { ...compact };
}

/** Accept app references only when server and tool match the item, so tools cannot impersonate another app source. */
export function mcpAppFromToolItem(item: {
  readonly toolName: string | null | undefined;
  readonly output?: unknown;
}): McpAppReference | undefined {
  // Valid MCP app tool names always carry a server qualifier (`server.tool` or `mcp__server__tool`).
  const toolName = item.toolName;
  if (
    item.output == null ||
    !toolName ||
    (!toolName.includes(".") && !toolName.startsWith("mcp__"))
  ) {
    return undefined;
  }
  const app = compactDynamicToolOutput(item.output)?.[MCP_APP_OUTPUT_KEY];
  return app !== undefined &&
    (toolName === `${app.server}.${app.tool}` ||
      toolName === claudeMcpToolName(app.server, app.tool))
    ? app
    : undefined;
}

// A superset of every needle below, so most outputs are rejected by this single scan.
const FAILURE_HINT =
  /enoent|no such|no files found|not found|commandnotfound|not recognized|cannot (?:find path|be found)|exit/i;

/** Some providers report completion even when command output describes a failure. */
export function toolOutputIndicatesFailure(text: string): boolean {
  return (
    FAILURE_HINT.test(text) &&
    (/file not found|no files found|enoent|no such file|commandnotfoundexception|command not found|is not recognized as the name of a cmdlet|a parameter cannot be found that matches parameter name/i.test(
      text,
    ) ||
      (/cannot find path/i.test(text) && /because it does not exist/i.test(text)) ||
      (/is not recognized/i.test(text) && /the term '/i.test(text)) ||
      /exit(?:ed)? with exit code\s+[1-9]\d*/i.test(text) ||
      /exit code\s*[:\s]\s*[1-9]\d*\b/i.test(text))
  );
}

/** Whether a command failed. A reported exit code outranks text in its output. */
export function commandIndicatesFailure(command: {
  readonly exitCode?: number | undefined;
  readonly outputIndicatesFailure?: boolean | undefined;
  readonly output?: string | undefined;
}): boolean {
  if (command.exitCode !== undefined) return command.exitCode !== 0;
  const output = command.output ?? "";
  // Exit markers print last, so check the tail as well as the head.
  return (
    command.outputIndicatesFailure === true ||
    toolOutputIndicatesFailure(output.slice(0, 32_768)) ||
    (output.length > 32_768 && toolOutputIndicatesFailure(output.slice(-32_768)))
  );
}

export interface ToolOutputImage {
  readonly mimeType: string;
  readonly data?: string;
}

/** Raster types only, so agent SVG/HTML cannot be served inline. */
export function readToolOutputImage(block: unknown): ToolOutputImage | null {
  if (!Predicate.isObject(block) || block.type !== "image") return null;
  const source = Predicate.isObject(block.source) ? block.source : undefined;
  if (source !== undefined && source.type !== "base64") return null;
  const mimeType = source === undefined ? block.mimeType : source.media_type;
  const data = source === undefined ? block.data : source.data;
  if (typeof mimeType !== "string" || !isProviderSendTurnSupportedImageMimeType(mimeType)) {
    return null;
  }
  const image = { mimeType: mimeType.toLowerCase() };
  return typeof data === "string" ? { ...image, data } : image;
}

function outputBlocks(value: unknown): ReadonlyArray<unknown> {
  if (Array.isArray(value)) return value;
  if (Predicate.isObject(value) && Array.isArray(value.content)) return value.content;
  return [value];
}

export const MAX_TOOL_OUTPUT_IMAGES = 8;

export const MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH =
  Math.ceil(PROVIDER_SEND_TURN_MAX_IMAGE_BYTES / 3) * 4;

export function toolOutputImageBlocks(value: unknown): ReadonlyArray<unknown> {
  const blocks: unknown[] = [];
  for (const block of outputBlocks(value)) {
    if (readToolOutputImage(block) === null) continue;
    blocks.push(block);
    if (blocks.length === MAX_TOOL_OUTPUT_IMAGES) break;
  }
  return blocks;
}

/** Order defines the shared tool-output-image asset index. */
export function toolOutputImages(value: unknown): ReadonlyArray<ToolOutputImage> {
  return toolOutputImageBlocks(value).flatMap((block) => readToolOutputImage(block) ?? []);
}

export function mcpToolResultOutput(result: {
  readonly content?: unknown;
  readonly structuredContent?: unknown;
}): unknown {
  const structuredContent =
    (Array.isArray(result.structuredContent) || Predicate.isObject(result.structuredContent)) &&
    Object.keys(result.structuredContent).length === 0
      ? undefined
      : result.structuredContent;
  if (structuredContent != null && toolOutputImages(result.content).length > 0) {
    return { content: result.content, structuredContent };
  }
  return structuredContent ?? result.content;
}

export function omitToolOutputImageData(value: unknown): unknown {
  const omit = (block: unknown) => {
    const image = readToolOutputImage(block);
    return image?.data === undefined ? block : { type: "image", mimeType: image.mimeType };
  };
  if (Array.isArray(value)) return value.map(omit);
  if (Predicate.isObject(value) && Array.isArray(value.content)) {
    return { ...value, content: value.content.map(omit) };
  }
  return omit(value);
}
