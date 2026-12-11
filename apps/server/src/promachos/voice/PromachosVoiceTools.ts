import {
  type AuthEnvironmentScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2Command,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type ProviderUserInputAnswers,
  type RuntimeMode,
  RuntimeRequestId,
  type ThreadId,
} from "@t3tools/contracts";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { isStreamingNoReplyPrefix, presentAssistantReply } from "@t3tools/shared/noReply";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Detached process-group spawn and tree kill for run_command.
import * as NodeChildProcess from "node:child_process";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Bounded chunked FileHandle reads for read_file and synchronous shell probe.
import * as NodeFS from "node:fs";

import { requiredScopesForRpcCall } from "../../auth/RpcAuthorization.ts";
import { turnItemsSinceContextBoundary } from "../../orchestration-v2/contextBoundary.ts";
import * as Orchestrator from "../../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../../serverSettings.ts";
import {
  DEFAULT_PROMACHOS_VOICE_SHELL_TIMEOUT_MS,
  MAX_PROMACHOS_VOICE_SHELL_TIMEOUT_MS,
} from "./PromachosVoiceConfig.ts";
import type { PromachosVoiceContextmdSession } from "./PromachosVoiceContextmd.ts";
import {
  PromachosVoiceMcpBridge,
  boundVoiceMcpResponse,
  voiceMcpToolExclusionReason,
} from "./PromachosVoiceMcpBridge.ts";
import { deriveVoiceTurnItemRunFacts } from "./PromachosVoiceNarration.ts";

export const MAX_VOICE_READ_FILE_BYTES = 8 * 1024;
export const MAX_VOICE_RUN_COMMAND_OUTPUT_BYTES = 6 * 1024;
const MIN_VOICE_SHELL_TIMEOUT_MS = 1_000;
const KILL_GRACE_MS = 250;

const EXIT_PRINTED_FAILURE =
  /\bexit(?:[ _-]?(?:code|status))?\s*[=:]\s*([1-9][0-9]{0,2})\b|\bexit[ _-]?(?:code|status)\s+([1-9][0-9]{0,2})\b/iu;

const DIRECT_VOICE_MCP_TOOLS: ReadonlySet<string> = new Set([
  "delegate_task",
  "task_status",
  "t3_thread_list",
  "t3_thread_read",
  "t3_thread_send",
  "t3_environment_links",
  "web_search",
  "web_read",
  "schedule_task",
]);

export interface PromachosVoiceToolCall {
  readonly id: string;
  readonly name: string;
  readonly args?: Readonly<Record<string, unknown>> | undefined;
}

export interface PromachosVoiceToolExecutionResult {
  readonly id: string;
  readonly name: string;
  readonly status: "completed" | "refused";
  readonly summary: string;
  readonly response: Readonly<Record<string, unknown>>;
}

function findActiveRun(runs: ReadonlyArray<OrchestrationV2Run>): OrchestrationV2Run | undefined {
  return runs.findLast(
    (run) => run.status === "running" || run.status === "waiting" || run.status === "preparing",
  );
}

function isPendingStatus(status: OrchestrationV2TurnItem["status"]): boolean {
  return status === "pending" || status === "running" || status === "waiting";
}

function formatDispatchFailure(error: {
  readonly message: string;
  readonly cause?: unknown;
}): string {
  if (typeof error.cause === "string" && error.cause.trim().length > 0) {
    return error.cause.trim();
  }
  if (error.cause instanceof Error && error.cause.message.trim().length > 0) {
    return error.cause.message.trim();
  }
  return error.message;
}

function normalizeAnswers(raw: unknown): ProviderUserInputAnswers | null {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) return null;
  const result: Record<string, string | ReadonlyArray<string>> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (typeof value === "string") {
      result[key] = value;
    } else if (Array.isArray(value) && value.every((entry) => typeof entry === "string")) {
      result[key] = value;
    } else if (value !== null && value !== undefined) {
      result[key] = String(value);
    }
  }
  return Object.keys(result).length > 0 ? result : null;
}

function stringArg(args: Readonly<Record<string, unknown>> | undefined, key: string): string {
  const value = args?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function optionalPositiveIntArg(
  args: Readonly<Record<string, unknown>> | undefined,
  key: string,
): number | undefined {
  const value = args?.[key];
  if (typeof value !== "number" || !Number.isFinite(value)) return undefined;
  const int = Math.floor(value);
  return int >= 1 ? int : undefined;
}

function optionalNonNegativeIntArg(
  args: Readonly<Record<string, unknown>> | undefined,
  key: string,
): number | undefined {
  const value = args?.[key];
  if (typeof value !== "number" || !Number.isFinite(value)) return undefined;
  const int = Math.floor(value);
  return int >= 0 ? int : undefined;
}

function asRecordArg(
  args: Readonly<Record<string, unknown>> | undefined,
  key: string,
): Record<string, unknown> | undefined {
  const value = args?.[key];
  if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
  return value as Record<string, unknown>;
}

const READ_FILE_CHUNK_BYTES = 16 * 1024;
const READ_FILE_BINARY_PROBE_BYTES = 8 * 1024;
const READ_FILE_TRUNCATION_SUFFIX = "\n...[truncated]";
const READ_FILE_TRUNCATION_SUFFIX_BYTES = Buffer.byteLength(READ_FILE_TRUNCATION_SUFFIX, "utf8");

function hasBinaryNullByte(bytes: Uint8Array, limit = bytes.byteLength): boolean {
  const checkLen = Math.min(bytes.byteLength, limit);
  for (let i = 0; i < checkLen; i += 1) {
    if (bytes[i] === 0) return true;
  }
  return false;
}

function trimIncompleteTrailingUtf8(buf: Buffer, end: number): number {
  const clamped = Math.min(buf.byteLength, Math.max(0, end));
  if (clamped === 0) return 0;
  const last = buf[clamped - 1]!;
  if (last < 0x80) return clamped;
  let continuations = 0;
  let idx = clamped - 1;
  while (idx >= 0 && continuations < 3 && (buf[idx]! & 0xc0) === 0x80) {
    continuations += 1;
    idx -= 1;
  }
  if (idx < 0) return clamped;
  const lead = buf[idx]!;
  let expectedLen = 1;
  if ((lead & 0xe0) === 0xc0) expectedLen = 2;
  else if ((lead & 0xf0) === 0xe0) expectedLen = 3;
  else if ((lead & 0xf8) === 0xf0) expectedLen = 4;
  else return clamped;
  return continuations + 1 < expectedLen ? idx : clamped;
}

function decodeUtf8Strict(bytes: Uint8Array): string | null {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return null;
  }
}

type BoundedFileReadResult =
  | { readonly kind: "not_found" }
  | { readonly kind: "not_a_file"; readonly error: string }
  | { readonly kind: "binary"; readonly error: string }
  | { readonly kind: "read_failed"; readonly error: string }
  | { readonly kind: "invalid_line_range"; readonly totalLines: number; readonly error: string }
  | { readonly kind: "invalid_byte_offset"; readonly totalBytes: number; readonly error: string }
  | {
      readonly kind: "ok";
      readonly content: string;
      readonly startLine?: number | undefined;
      readonly endLine?: number | undefined;
      readonly totalLines?: number | undefined;
      readonly nextStartLine?: number | undefined;
      readonly startByte: number;
      readonly endByte: number;
      readonly nextByteOffset?: number | undefined;
      readonly totalBytes: number;
      readonly truncated: boolean;
      readonly truncatedMidLine?: boolean | undefined;
      readonly reachedEof: boolean;
    };

async function readBoundedTextFileHandle(
  fh: NodeFS.promises.FileHandle,
  resolvedPath: string,
  options: {
    readonly startLine?: number | undefined;
    readonly endLine?: number | undefined;
    readonly byteOffset?: number | undefined;
    readonly maxBytes: number;
  },
): Promise<BoundedFileReadResult> {
  const stat = await fh.stat();
  if (!stat.isFile()) {
    return {
      kind: "not_a_file",
      error: `Path is not a regular file: ${resolvedPath}`,
    };
  }
  const totalBytes = stat.size;
  const { startLine, endLine, byteOffset, maxBytes } = options;

  if (totalBytes === 0) {
    if (byteOffset !== undefined && byteOffset > 0) {
      return {
        kind: "invalid_byte_offset",
        totalBytes: 0,
        error: `Requested byteOffset ${byteOffset} is out of bounds for empty file.`,
      };
    }
    if (startLine !== undefined && startLine > 1) {
      return {
        kind: "invalid_line_range",
        totalLines: 1,
        error: `Requested line range ${startLine}-${endLine ?? 1} is out of bounds for empty file.`,
      };
    }
    return {
      kind: "ok",
      content: "",
      startLine: 1,
      endLine: 1,
      totalLines: 1,
      startByte: 0,
      endByte: 0,
      totalBytes,
      truncated: false,
      reachedEof: true,
    };
  }

  // Probe at most the first 8 KiB for binary NUL bytes and UTF-8 validity before reading further.
  const probeLen = Math.min(READ_FILE_BINARY_PROBE_BYTES, totalBytes);
  const probeBuf = Buffer.allocUnsafe(probeLen);
  const probeRead = await fh.read(probeBuf, 0, probeLen, 0);
  if (probeRead.bytesRead === 0) {
    // File was truncated to empty between stat() and read(); return empty EOF without looping.
    if (byteOffset !== undefined && byteOffset > 0) {
      return {
        kind: "invalid_byte_offset",
        totalBytes: 0,
        error: `Requested byteOffset ${byteOffset} is out of bounds for empty file.`,
      };
    }
    if (startLine !== undefined && startLine > 1) {
      return {
        kind: "invalid_line_range",
        totalLines: 1,
        error: `Requested line range ${startLine}-${endLine ?? 1} is out of bounds for empty file.`,
      };
    }
    return {
      kind: "ok",
      content: "",
      startLine: 1,
      endLine: 1,
      totalLines: 1,
      startByte: 0,
      endByte: 0,
      totalBytes,
      truncated: false,
      reachedEof: true,
    };
  }
  const probeSlice = probeBuf.subarray(0, probeRead.bytesRead);
  if (hasBinaryNullByte(probeSlice)) {
    return {
      kind: "binary",
      error: "File appears to be binary and cannot be read as UTF-8 text.",
    };
  }
  const probeCheckEnd =
    probeRead.bytesRead < totalBytes
      ? trimIncompleteTrailingUtf8(probeSlice, probeRead.bytesRead)
      : probeRead.bytesRead;
  if (decodeUtf8Strict(probeSlice.subarray(0, probeCheckEnd)) === null) {
    return {
      kind: "binary",
      error: "File is not valid UTF-8 text.",
    };
  }

  // Byte-paged mode: reads bounded window starting at byteOffset (used to page >8 KiB long lines).
  if (byteOffset !== undefined) {
    if (byteOffset >= totalBytes) {
      return {
        kind: "invalid_byte_offset",
        totalBytes,
        error: `Requested byteOffset ${byteOffset} is out of bounds for file of ${totalBytes} bytes.`,
      };
    }
    const remainingFileBytes = totalBytes - byteOffset;
    const toRead = Math.min(maxBytes + 4, remainingFileBytes);
    const windowBuf = Buffer.allocUnsafe(toRead);
    let filled = 0;
    let hitEarlyEof = false;
    while (filled < toRead) {
      const res = await fh.read(windowBuf, filled, toRead - filled, byteOffset + filled);
      if (res.bytesRead === 0) {
        hitEarlyEof = true;
        break;
      }
      filled += res.bytesRead;
    }
    if (filled === 0) {
      return {
        kind: "invalid_byte_offset",
        totalBytes: byteOffset,
        error: `Requested byteOffset ${byteOffset} is at or beyond EOF.`,
      };
    }
    const actualSlice = windowBuf.subarray(0, filled);
    if (hasBinaryNullByte(actualSlice)) {
      return {
        kind: "binary",
        error: "File appears to be binary and cannot be read as UTF-8 text.",
      };
    }

    const fitsCompletely = (hitEarlyEof || byteOffset + filled >= totalBytes) && filled <= maxBytes;
    const emittedBytes = fitsCompletely
      ? filled
      : trimIncompleteTrailingUtf8(
          actualSlice,
          Math.min(filled, Math.max(0, maxBytes - READ_FILE_TRUNCATION_SUFFIX_BYTES)),
        );
    const decoded = decodeUtf8Strict(actualSlice.subarray(0, emittedBytes));
    if (decoded === null) {
      return {
        kind: "binary",
        error: "File is not valid UTF-8 text at the requested byteOffset.",
      };
    }
    const endByte = byteOffset + emittedBytes;
    const reachedEof = (hitEarlyEof && emittedBytes === filled) || endByte >= totalBytes;
    const truncated = !reachedEof;
    return {
      kind: "ok",
      content: truncated ? `${decoded}${READ_FILE_TRUNCATION_SUFFIX}` : decoded,
      startByte: byteOffset,
      endByte,
      ...(reachedEof ? {} : { nextByteOffset: endByte }),
      totalBytes,
      truncated,
      reachedEof,
    };
  }

  // Line-based streaming mode: scans in bounded 16 KiB chunks and stops as soon as endLine or maxBytes is satisfied.
  const effectiveStart = startLine ?? 1;
  if (endLine !== undefined && endLine < effectiveStart) {
    return {
      kind: "invalid_line_range",
      totalLines: 0,
      error: `Invalid line range ${effectiveStart}-${endLine}: endLine must be >= startLine.`,
    };
  }

  const chunkBuf = Buffer.allocUnsafe(READ_FILE_CHUNK_BYTES);
  const collectedLines: Array<{
    readonly lineNum: number;
    readonly buf: Buffer;
    readonly byteStart: number;
    readonly byteEnd: number;
  }> = [];
  let collectedBytes = 0;
  let currentLineChunks: Buffer[] = [];
  let currentLineBytes = 0;
  let currentLineStartByte = 0;
  let currentLine = 1;
  let fileOffset = 0;
  let truncated = false;
  let truncatedMidLine = false;
  let midLineBuf: Buffer | null = null;
  let midLineStartByte = 0;
  let stoppedAtEndLine = false;
  let reachedEof = false;

  const commitCurrentLine = (
    lineEndByte: number,
    hasMoreFileAfterLine: boolean,
  ): "continue" | "stop" => {
    const lineBuf =
      currentLineChunks.length === 1
        ? currentLineChunks[0]!
        : Buffer.concat(currentLineChunks, currentLineBytes);
    currentLineChunks = [];
    currentLineBytes = 0;

    if (hasBinaryNullByte(lineBuf)) {
      throw new Error("BINARY_NULL");
    }

    const willHaveMore = hasMoreFileAfterLine && (endLine === undefined || currentLine < endLine);
    const effectiveLimit = willHaveMore
      ? Math.max(0, maxBytes - READ_FILE_TRUNCATION_SUFFIX_BYTES)
      : maxBytes;

    if (collectedBytes + lineBuf.byteLength > effectiveLimit) {
      if (collectedLines.length > 0) {
        truncated = true;
        return "stop";
      }
      // Single line exceeds the output budget: emit its bounded UTF-8 prefix and report nextByteOffset.
      truncated = true;
      truncatedMidLine = true;
      midLineBuf = lineBuf;
      midLineStartByte = currentLineStartByte;
      return "stop";
    }

    collectedLines.push({
      lineNum: currentLine,
      buf: lineBuf,
      byteStart: currentLineStartByte,
      byteEnd: lineEndByte,
    });
    collectedBytes += lineBuf.byteLength;
    currentLine += 1;
    currentLineStartByte = lineEndByte;

    if (endLine !== undefined && currentLine > endLine) {
      stoppedAtEndLine = true;
      reachedEof = lineEndByte >= totalBytes;
      return "stop";
    }
    return "continue";
  };

  let usedProbe = false;
  try {
    outer: while (fileOffset < totalBytes) {
      let chunkSlice: Buffer;
      if (!usedProbe) {
        usedProbe = true;
        chunkSlice = probeSlice;
      } else {
        const res = await fh.read(chunkBuf, 0, READ_FILE_CHUNK_BYTES, fileOffset);
        if (res.bytesRead === 0) {
          reachedEof = true;
          break;
        }
        chunkSlice = chunkBuf.subarray(0, res.bytesRead);
      }
      if (chunkSlice.byteLength === 0) {
        reachedEof = true;
        break;
      }

      let cursor = 0;
      while (cursor < chunkSlice.byteLength) {
        const newlineIdx = chunkSlice.indexOf(0x0a, cursor);
        if (currentLine < effectiveStart) {
          if (newlineIdx === -1) {
            cursor = chunkSlice.byteLength;
          } else {
            currentLine += 1;
            cursor = newlineIdx + 1;
            currentLineStartByte = fileOffset + cursor;
          }
          continue;
        }

        const segEnd = newlineIdx === -1 ? chunkSlice.byteLength : newlineIdx + 1;
        const segment = chunkSlice.subarray(cursor, segEnd);
        if (hasBinaryNullByte(segment)) {
          return {
            kind: "binary",
            error: "File appears to be binary and cannot be read as UTF-8 text.",
          };
        }

        const maxNeededForLine = maxBytes + 4;
        if (currentLineBytes < maxNeededForLine) {
          const take = Math.min(segment.byteLength, maxNeededForLine - currentLineBytes);
          currentLineChunks.push(Buffer.from(segment.subarray(0, take)));
          currentLineBytes += take;
        }

        // If this single line already exceeds the budget before reaching a newline, stop early without reading further!
        if (newlineIdx === -1 && collectedBytes + currentLineBytes > maxBytes) {
          if (collectedLines.length > 0) {
            truncated = true;
            break outer;
          }
          truncated = true;
          truncatedMidLine = true;
          midLineBuf = Buffer.concat(currentLineChunks, currentLineBytes);
          midLineStartByte = currentLineStartByte;
          break outer;
        }

        if (newlineIdx !== -1) {
          const lineEndByte = fileOffset + segEnd;
          const action = commitCurrentLine(lineEndByte, lineEndByte < totalBytes);
          cursor = segEnd;
          if (action === "stop") {
            break outer;
          }
        } else {
          cursor = segEnd;
        }
      }

      fileOffset += chunkSlice.byteLength;
    }

    if (!truncated && !stoppedAtEndLine) {
      reachedEof = true;
      if (currentLine >= effectiveStart && currentLineBytes > 0) {
        commitCurrentLine(fileOffset, false);
      }
    }
  } catch (error) {
    if (error instanceof Error && error.message === "BINARY_NULL") {
      return {
        kind: "binary",
        error: "File appears to be binary and cannot be read as UTF-8 text.",
      };
    }
    throw error;
  }

  if (truncatedMidLine && midLineBuf !== null) {
    const budget = Math.max(0, maxBytes - READ_FILE_TRUNCATION_SUFFIX_BYTES);
    const emittedBytes = trimIncompleteTrailingUtf8(
      midLineBuf,
      Math.min(midLineBuf.byteLength, budget),
    );
    const decoded = decodeUtf8Strict(midLineBuf.subarray(0, emittedBytes));
    if (decoded === null) {
      return {
        kind: "binary",
        error: "File is not valid UTF-8 text.",
      };
    }
    const endByte = midLineStartByte + emittedBytes;
    return {
      kind: "ok",
      content: `${decoded}${READ_FILE_TRUNCATION_SUFFIX}`,
      startLine: effectiveStart,
      endLine: effectiveStart,
      startByte: midLineStartByte,
      endByte,
      nextByteOffset: endByte,
      totalBytes,
      truncated: true,
      truncatedMidLine: true,
      reachedEof: false,
    };
  }

  if (collectedLines.length === 0) {
    const totalLines = Math.max(1, currentLine - 1);
    return {
      kind: "invalid_line_range",
      totalLines,
      error: `Requested line range ${effectiveStart}-${endLine ?? totalLines} is out of bounds for file with ${totalLines} lines.`,
    };
  }

  const first = collectedLines[0]!;
  const last = collectedLines[collectedLines.length - 1]!;
  const rawCombined = Buffer.concat(
    collectedLines.map((line) => line.buf),
    collectedBytes,
  );
  const decoded = decodeUtf8Strict(rawCombined);
  if (decoded === null) {
    return {
      kind: "binary",
      error: "File is not valid UTF-8 text.",
    };
  }

  const isWholeFile = startLine === undefined && endLine === undefined && !truncated;
  const normalizedText = isWholeFile ? decoded : decoded.replace(/\r?\n$/u, "");
  const finalContent = truncated
    ? `${normalizedText}${READ_FILE_TRUNCATION_SUFFIX}`
    : normalizedText;

  return {
    kind: "ok",
    content: finalContent,
    startLine: first.lineNum,
    endLine: last.lineNum,
    ...(reachedEof ? { totalLines: last.lineNum } : {}),
    ...(reachedEof ? {} : { nextStartLine: last.lineNum + 1 }),
    startByte: first.byteStart,
    endByte: last.byteEnd,
    totalBytes,
    truncated,
    reachedEof,
  };
}

class VoiceFileReadIoError extends Schema.TaggedError<
  VoiceFileReadIoError,
  { readonly brand: unique symbol }
>()("VoiceFileReadIoError", {
  code: Schema.String,
  message: Schema.String,
}) {}

function toVoiceFileReadIoError(error: unknown): VoiceFileReadIoError {
  const code =
    error !== null && typeof error === "object" && "code" in error
      ? String((error as { readonly code?: unknown }).code)
      : "";
  const message = error instanceof Error ? error.message : String(error);
  return new VoiceFileReadIoError({ code, message });
}

const readBoundedTextFile = (
  resolvedPath: string,
  options: {
    readonly startLine?: number | undefined;
    readonly endLine?: number | undefined;
    readonly byteOffset?: number | undefined;
    readonly maxBytes: number;
  },
): Effect.Effect<BoundedFileReadResult> =>
  Effect.acquireUseRelease(
    Effect.tryPromise({
      try: () =>
        // O_NONBLOCK prevents opening a FIFO/named pipe with no writer from blocking the event loop.
        NodeFS.promises.open(
          resolvedPath,
          NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NONBLOCK ?? 0),
        ),
      catch: toVoiceFileReadIoError,
    }),
    (fh) =>
      Effect.tryPromise({
        try: () => readBoundedTextFileHandle(fh, resolvedPath, options),
        catch: toVoiceFileReadIoError,
      }),
    (fh) => Effect.promise(() => fh.close()).pipe(Effect.ignore),
  ).pipe(
    Effect.catch((error): Effect.Effect<BoundedFileReadResult> => {
      if (error.code === "ENOENT" || error.code === "ENOTDIR") {
        return Effect.succeed({ kind: "not_found" });
      }
      if (error.code === "EISDIR" || error.code === "ENXIO") {
        return Effect.succeed({
          kind: "not_a_file",
          error: `Path is not a regular file (${error.code}): ${resolvedPath}`,
        });
      }
      return Effect.succeed({
        kind: "read_failed",
        error: `Could not read file ${resolvedPath}: ${error.message}`,
      });
    }),
  );

function selectCommandShell(
  command: string,
  platform: NodeJS.Platform,
): {
  readonly isWin: boolean;
  readonly shell: string;
  readonly shellArgs: ReadonlyArray<string>;
} {
  const isWin = platform === "win32";
  if (isWin) {
    return {
      isWin: true,
      shell: process.env.COMSPEC || "cmd.exe",
      shellArgs: ["/d", "/s", "/c", command],
    };
  }
  return {
    isWin: false,
    shell: NodeFS.existsSync("/bin/bash") ? "/bin/bash" : "/bin/sh",
    shellArgs: ["-c", command],
  };
}

function killProcessTree(child: NodeChildProcess.ChildProcess, platform: NodeJS.Platform): void {
  const pid = child.pid;
  if (pid === undefined || pid <= 0) {
    try {
      child.kill("SIGKILL");
    } catch {
      // Ignore already exited processes.
    }
    return;
  }

  if (platform === "win32") {
    try {
      NodeChildProcess.spawn("taskkill", ["/pid", String(pid), "/T", "/F"], {
        stdio: "ignore",
        windowsHide: true,
      });
    } catch {
      try {
        child.kill("SIGKILL");
      } catch {
        // Ignore already exited processes.
      }
    }
    return;
  }

  // Signal the entire detached process group first with SIGTERM, then escalate to SIGKILL.
  try {
    process.kill(-pid, "SIGTERM");
  } catch {
    try {
      child.kill("SIGTERM");
    } catch {
      return;
    }
  }
  // oxlint-disable-next-line effecttsgo/global-timers -- Unref'd OS grace escalation after process-group SIGTERM.
  const timer = setTimeout(() => {
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      try {
        child.kill("SIGKILL");
      } catch {
        // Already exited.
      }
    }
  }, KILL_GRACE_MS);
  timer.unref();
}

interface ShellRunOutcome {
  readonly exitCode: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly output: string;
  readonly truncated: boolean;
  readonly timedOut: boolean;
  readonly spawnError?: string | undefined;
}

const runBoundedShellCommand = (input: {
  readonly command: string;
  readonly cwd: string;
  readonly platform: NodeJS.Platform;
  readonly timeoutMs: number;
  readonly maxOutputBytes: number;
}): Effect.Effect<ShellRunOutcome> => {
  const chunks: Buffer[] = [];
  let collectedBytes = 0;
  let truncated = false;

  const appendChunk = (chunk: Buffer) => {
    if (collectedBytes >= input.maxOutputBytes) {
      truncated = true;
      return;
    }
    const remaining = input.maxOutputBytes - collectedBytes;
    if (chunk.byteLength <= remaining) {
      chunks.push(chunk);
      collectedBytes += chunk.byteLength;
    } else {
      chunks.push(chunk.subarray(0, remaining));
      collectedBytes += remaining;
      truncated = true;
    }
  };

  const formatCollected = () => {
    const buf = Buffer.concat(chunks, collectedBytes);
    let end = buf.byteLength;
    if (truncated) {
      // Trim any partial trailing multi-byte UTF-8 sequence when byte-capped mid-stream.
      while (end > 0 && (buf[end - 1]! & 0xc0) === 0x80) {
        end -= 1;
      }
      if (end > 0 && (buf[end - 1]! & 0x80) !== 0) {
        end -= 1;
      }
    }
    const text = buf.subarray(0, end).toString("utf8");
    return truncated ? `${text}\n...[output truncated at ${input.maxOutputBytes} bytes]` : text;
  };

  const runEffect = Effect.callback<ShellRunOutcome>((resume) => {
    const { isWin, shell, shellArgs } = selectCommandShell(input.command, input.platform);

    let child: NodeChildProcess.ChildProcess;
    try {
      child = NodeChildProcess.spawn(shell, [...shellArgs], {
        cwd: input.cwd,
        detached: !isWin,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
    } catch (error) {
      resume(
        Effect.succeed({
          exitCode: null,
          signal: null,
          output: "",
          truncated: false,
          timedOut: false,
          spawnError: error instanceof Error ? error.message : String(error),
        }),
      );
      return;
    }

    let settled = false;
    const finish = (outcome: ShellRunOutcome) => {
      if (settled) return;
      settled = true;
      resume(Effect.succeed(outcome));
    };

    child.stdout?.on("data", (chunk: Buffer | string) => {
      appendChunk(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk);
    });
    child.stderr?.on("data", (chunk: Buffer | string) => {
      appendChunk(typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk);
    });

    child.on("error", (error) => {
      finish({
        exitCode: null,
        signal: null,
        output: formatCollected(),
        truncated,
        timedOut: false,
        spawnError: error.message,
      });
    });

    child.on("close", (code, signal) => {
      finish({
        exitCode: code,
        signal,
        output: formatCollected(),
        truncated,
        timedOut: false,
      });
    });

    // Fiber interruption (timeout, tool_call_cancellation, or call hangup) kills the entire process group immediately.
    return Effect.sync(() => {
      if (!settled) {
        settled = true;
        killProcessTree(child, input.platform);
      }
    });
  });

  return runEffect.pipe(
    Effect.timeoutOption(Duration.millis(input.timeoutMs)),
    Effect.map(
      Option.getOrElse((): ShellRunOutcome => ({
        exitCode: null,
        signal: "SIGTERM",
        output: formatCollected(),
        truncated,
        timedOut: true,
      })),
    ),
  );
};

export const executePromachosVoiceToolCall = Effect.fn("PromachosVoice.executeToolCall")(
  function* (input: {
    readonly threadId: ThreadId;
    readonly sessionId?: string | undefined;
    readonly sessionScopes: ReadonlyArray<AuthEnvironmentScope>;
    readonly initialKitText?: string | undefined;
    readonly workspaceRoot?: string | null | undefined;
    readonly maxRuntimeMode?: RuntimeMode | undefined;
    readonly contextmd?: PromachosVoiceContextmdSession | undefined;
    readonly mcpBridge?: PromachosVoiceMcpBridge["Service"] | undefined;
    readonly shellTimeoutMs?: number | undefined;
    readonly maxShellTimeoutMs?: number | undefined;
    readonly call: PromachosVoiceToolCall;
  }): Effect.fn.Return<
    PromachosVoiceToolExecutionResult,
    never,
    Orchestrator.OrchestratorV2 | ProjectionStore.ProjectionStoreV2 | SecureRandom.SecureRandom
  > {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const random = yield* SecureRandom.SecureRandom;
    const fileSystemOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
    const pathOpt = yield* Effect.serviceOption(Path.Path);
    const mcpBridgeOpt = yield* Effect.serviceOption(PromachosVoiceMcpBridge);
    const serverSettingsOpt = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
    const home = yield* HostProcess.HomeDirectory;
    const platform = yield* HostProcess.Platform;
    const mcpBridge = input.mcpBridge ?? Option.getOrUndefined(mcpBridgeOpt);
    const managedRuntimeCeiling =
      input.maxRuntimeMode ??
      Option.getOrUndefined(serverSettingsOpt)?.managedPolicy?.limits?.maxRuntimeMode;
    const { threadId, sessionScopes, call } = input;
    const args = call.args;

    const missingScopeForCommand = (
      command: OrchestrationV2Command,
    ): AuthEnvironmentScope | undefined =>
      requiredScopesForRpcCall(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, command).find(
        (scope) => !sessionScopes.includes(scope),
      );

    const refuseMissingScope = (
      requiredScope: AuthEnvironmentScope,
    ): PromachosVoiceToolExecutionResult => ({
      id: call.id,
      name: call.name,
      status: "refused",
      summary: `Session lacks required scope ${requiredScope}.`,
      response: {
        status: "refused",
        reason: "insufficient_scope",
        requiredScope,
        message: `This action requires the '${requiredScope}' permission scope, which this session does not have.`,
      },
    });

    const nextCommandId = (tag: string) =>
      random.uuidV4().pipe(
        Effect.orDie,
        Effect.map((id) => CommandId.make(`promachos-voice:${tag}:${id}`)),
      );

    switch (call.name) {
      case "send_message": {
        const text = stringArg(args, "text");
        if (text.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Empty message text rejected.",
            response: { status: "rejected", error: "text is required and must be non-empty." },
          };
        }
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        const commandId = yield* nextCommandId("send");
        const messageId = MessageId.make(`voice-msg:${yield* random.uuidV4().pipe(Effect.orDie)}`);
        const dispatchMode =
          activeRun !== undefined
            ? ({ type: "queue_after_active" } as const)
            : ({ type: "start_immediately" } as const);
        const shouldPrependKit =
          input.initialKitText !== undefined &&
          input.initialKitText.trim().length > 0 &&
          (records === null || records.runs.length === 0);
        const dispatchText = shouldPrependKit
          ? [input.initialKitText!.trim(), text].join("\n\n")
          : text;

        const command = {
          type: "message.dispatch",
          commandId,
          threadId,
          messageId,
          text: dispatchText,
          attachments: [],
          createdBy: "user",
          creationSource: "server",
          dispatchMode,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }

        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Message dispatch failed.",
            response: {
              status: "rejected",
              commandId,
              error: formatDispatchFailure(result.failure),
            },
          };
        }

        const runEvent = result.success.storedEvents.find(
          ({ event }) => event.type === "run.created" || event.type === "run.updated",
        );
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary:
            dispatchMode.type === "queue_after_active"
              ? "Queued message for thread agent."
              : "Started thread agent run.",
          response: {
            status: "accepted",
            commandId,
            messageId,
            sequence: result.success.sequence,
            dispatchMode: dispatchMode.type,
            runId: result.success.admittedRun?.runId ?? runEvent?.event.runId ?? null,
          },
        };
      }

      case "steer": {
        const text = stringArg(args, "text");
        if (text.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Empty steer text rejected.",
            response: { status: "rejected", error: "text is required and must be non-empty." },
          };
        }
        const urgent = args?.urgent === true;
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        if (activeRun === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "No active run to steer.",
            response: {
              status: "no_active_run",
              error: "No active run is currently running on this thread; use send_message instead.",
            },
          };
        }
        const commandId = yield* nextCommandId("steer");
        const messageId = MessageId.make(
          `voice-steer:${yield* random.uuidV4().pipe(Effect.orDie)}`,
        );
        const dispatchMode = urgent
          ? ({ type: "restart_active", targetRunId: activeRun.id } as const)
          : ({ type: "steer_active", targetRunId: activeRun.id } as const);

        const command = {
          type: "message.dispatch",
          commandId,
          threadId,
          messageId,
          text,
          attachments: [],
          createdBy: "user",
          creationSource: "server",
          deliveryIntent: urgent ? "restart" : "steer",
          dispatchMode,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }

        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Steer dispatch failed.",
            response: {
              status: "rejected",
              commandId,
              targetRunId: activeRun.id,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: urgent ? "Requested urgent restart with steer." : "Steered active run.",
          response: {
            status: "accepted",
            commandId,
            messageId,
            sequence: result.success.sequence,
            targetRunId: activeRun.id,
            dispatchMode: dispatchMode.type,
          },
        };
      }

      case "interrupt": {
        const reason = stringArg(args, "reason") || "Stopped by user during voice call";
        const records = yield* projections
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.orElseSucceed(() => null));
        const activeRun = records ? findActiveRun(records.runs) : undefined;
        if (activeRun === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "completed",
            summary: "No active run to interrupt.",
            response: { status: "no_active_run", runId: null },
          };
        }
        const commandId = yield* nextCommandId("interrupt");
        const command = {
          type: "thread.stop",
          commandId,
          threadId,
          reason,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }
        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Interrupt failed.",
            response: {
              status: "rejected",
              commandId,
              runId: activeRun.id,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: "Interrupted active run.",
          response: {
            status: "accepted",
            commandId,
            sequence: result.success.sequence,
            runId: activeRun.id,
          },
        };
      }

      case "get_status": {
        if (!sessionScopes.includes(AuthOrchestrationReadScope)) {
          return refuseMissingScope(AuthOrchestrationReadScope);
        }
        const records = yield* projections
          .getThreadRecords(threadId, ["runs", "turnItems", "runtimeRequests"])
          .pipe(Effect.orElseSucceed(() => null));
        if (records === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Thread not found.",
            response: { status: "error", error: "Thread not found." },
          };
        }
        const activeRun = findActiveRun(records.runs);
        const queuedRunsCount = records.runs.filter((run) => run.status === "queued").length;
        const visibleSinceBoundary = turnItemsSinceContextBoundary({
          runs: records.runs,
          turnItems: records.turnItems,
        }).turnItems;
        const runFacts = deriveVoiceTurnItemRunFacts(records.turnItems);
        let latestAssistantMessage: string | null = null;
        for (let index = visibleSinceBoundary.length - 1; index >= 0; index -= 1) {
          const item = visibleSinceBoundary[index]!;
          if (item.type !== "assistant_message") continue;
          if (item.streaming && isStreamingNoReplyPrefix(item.text)) continue;
          const facts = item.runId === null ? undefined : runFacts.get(item.runId);
          const hasAttachments = (item.attachments?.length ?? 0) > 0;
          const presented = presentAssistantReply(item.text, {
            streaming: item.streaming,
            runHasUser: facts?.runHasUser,
            runHasFailedSendToUser: facts?.runHasFailedSendToUser ?? false,
            hasAttachments,
          });
          if (presented.kind === "hidden") continue;
          if (presented.kind === "noReplyNote") {
            latestAssistantMessage = hasAttachments ? "No reply (sent attachments)." : "No reply";
            break;
          }
          const text = presented.text.trim();
          if (text.length === 0) continue;
          latestAssistantMessage = text.slice(0, 800);
          break;
        }
        const pendingUserInputRequests = records.turnItems
          .filter(
            (
              item,
            ): item is Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }> =>
              item.type === "user_input_request" && isPendingStatus(item.status),
          )
          .map((item) => ({
            requestId: item.requestId,
            questions: item.questions.map((q) => ({
              id: q.id,
              header: q.header,
              question: q.question,
              options: q.options.map((opt) => opt.label),
            })),
          }));
        const pendingApprovalRequests = records.turnItems
          .filter(
            (
              item,
            ): item is Extract<OrchestrationV2TurnItem, { readonly type: "approval_request" }> =>
              item.type === "approval_request" && isPendingStatus(item.status),
          )
          .map((item) => ({
            requestId: item.requestId,
            requestKind: item.requestKind,
            prompt: item.prompt ?? null,
            reason: item.reason ?? null,
            voiceApprovalAllowed: false,
            instruction:
              "Approval requests cannot be approved over voice; narrate this card and ask the user to tap Approve or Deny in chat.",
          }));

        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: activeRun ? `Run is ${activeRun.status}.` : "Thread is idle.",
          response: {
            status: "ok",
            threadTitle: records.thread.title,
            activeRun: activeRun
              ? {
                  runId: activeRun.id,
                  status: activeRun.status,
                  ordinal: activeRun.ordinal,
                }
              : null,
            queuedRunsCount,
            latestAssistantMessage,
            pendingUserInputRequests,
            pendingApprovalRequests,
          },
        };
      }

      case "answer_request": {
        const rawRequestId = stringArg(args, "requestId");
        if (rawRequestId.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Missing requestId.",
            response: {
              status: "refused",
              reason: "missing_request_id",
              error: "requestId is required.",
            },
          };
        }
        const requestId = RuntimeRequestId.make(rawRequestId);
        const records = yield* projections
          .getThreadRecords(threadId, ["turnItems", "runtimeRequests"])
          .pipe(Effect.orElseSucceed(() => null));
        if (records === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Thread not found.",
            response: { status: "refused", reason: "thread_not_found", error: "Thread not found." },
          };
        }

        // Explicitly refuse any approval_request (checked via both runtimeRequests and turnItems).
        const runtimeRequest = records.runtimeRequests.find((req) => req.id === requestId);
        const approvalItem = records.turnItems.find(
          (item) => item.type === "approval_request" && item.requestId === requestId,
        );
        if (
          approvalItem !== undefined ||
          (runtimeRequest !== undefined && runtimeRequest.kind !== "user_input")
        ) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Refused approval_request over voice.",
            response: {
              status: "refused",
              reason: "approval_requires_chat_confirmation",
              requestId,
              message:
                "Approval requests cannot be approved or denied over voice. Tell the user what needs approval and ask them to tap Approve or Deny on the approval card in chat.",
            },
          };
        }

        const userInputItem = records.turnItems.find(
          (
            item,
          ): item is Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }> =>
            item.type === "user_input_request" && item.requestId === requestId,
        );
        if (userInputItem === undefined || !isPendingStatus(userInputItem.status)) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Pending user_input_request not found.",
            response: {
              status: "refused",
              reason: "request_not_pending_user_input",
              requestId,
              message: "No pending user_input_request was found for this requestId.",
            },
          };
        }

        const answers = normalizeAnswers(args?.answers);
        if (answers === null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Invalid answers payload.",
            response: {
              status: "refused",
              reason: "invalid_answers",
              requestId,
              message: "answers must be a non-empty map of questionId to answer string(s).",
            },
          };
        }

        const commandId = yield* nextCommandId("answer-request");
        const command = {
          type: "runtime-request.respond",
          commandId,
          threadId,
          requestId,
          answers,
        } as const;
        const missingScope = missingScopeForCommand(command);
        if (missingScope !== undefined) {
          return refuseMissingScope(missingScope);
        }
        const result = yield* orchestrator.dispatch(command).pipe(Effect.result);

        if (result._tag === "Failure") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Failed to submit answer.",
            response: {
              status: "rejected",
              commandId,
              requestId,
              error: formatDispatchFailure(result.failure),
            },
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: "Submitted answer to pending question.",
          response: {
            status: "accepted",
            commandId,
            sequence: result.success.sequence,
            requestId,
          },
        };
      }

      case "read_file": {
        if (!sessionScopes.includes(AuthOrchestrationReadScope)) {
          return refuseMissingScope(AuthOrchestrationReadScope);
        }
        const rawPath = stringArg(args, "path");
        if (rawPath.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Missing path for read_file.",
            response: { status: "refused", error: "path is required and must be non-empty." },
          };
        }
        if (Option.isNone(pathOpt)) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Filesystem access is unavailable.",
            response: { status: "refused", error: "Filesystem service is unavailable." },
          };
        }
        const pathSvc = pathOpt.value;
        const baseDir = input.workspaceRoot ?? process.cwd();
        const expanded = expandHomePath(rawPath, home);
        const resolvedPath = pathSvc.isAbsolute(expanded)
          ? pathSvc.resolve(expanded)
          : pathSvc.resolve(baseDir, expanded);

        let advisoryText: string | undefined;
        if (input.contextmd !== undefined) {
          const pre = yield* input.contextmd.checkPreTool({
            tool: "read_file",
            toolInput: { path: resolvedPath },
            cwd: baseDir,
            resolvedReadPath: resolvedPath,
          });
          if (pre.blocked) {
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Blocked by ContextMD must-know-before rule.",
              response: {
                status: "refused",
                reason: "contextmd_must_know_before",
                path: resolvedPath,
                blockedEntryIds: pre.blockedEntryIds,
                message: pre.blockMessage,
              },
            };
          }
          advisoryText = pre.advisoryText;
        }

        const startLine = optionalPositiveIntArg(args, "startLine");
        const endLine = optionalPositiveIntArg(args, "endLine");
        const byteOffset = optionalNonNegativeIntArg(args, "byteOffset");
        const readResult = yield* readBoundedTextFile(resolvedPath, {
          startLine,
          endLine,
          byteOffset,
          maxBytes: MAX_VOICE_READ_FILE_BYTES,
        });

        switch (readResult.kind) {
          case "not_found":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "File not found or unreadable.",
              response: {
                status: "refused",
                reason: "file_not_found",
                path: resolvedPath,
                error: `File not found or unreadable: ${resolvedPath}`,
              },
            };
          case "not_a_file":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Path is not a regular file.",
              response: {
                status: "refused",
                reason: "not_a_file",
                path: resolvedPath,
                error: readResult.error,
              },
            };
          case "binary":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Refused binary or non-UTF-8 file.",
              response: {
                status: "refused",
                reason: "binary_file",
                path: resolvedPath,
                error: readResult.error,
              },
            };
          case "read_failed":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Failed to read file.",
              response: {
                status: "refused",
                reason: "read_failed",
                path: resolvedPath,
                error: readResult.error,
              },
            };
          case "invalid_line_range":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Invalid line range.",
              response: {
                status: "refused",
                reason: "invalid_line_range",
                path: resolvedPath,
                ...(readResult.totalLines > 0 ? { totalLines: readResult.totalLines } : {}),
                error: readResult.error,
              },
            };
          case "invalid_byte_offset":
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Invalid byte offset.",
              response: {
                status: "refused",
                reason: "invalid_byte_offset",
                path: resolvedPath,
                totalBytes: readResult.totalBytes,
                error: readResult.error,
              },
            };
          case "ok": {
            if (input.contextmd !== undefined) {
              yield* input.contextmd.recordFileReadRange({
                resolvedPath,
                startByte: readResult.startByte,
                endByte: readResult.endByte,
                totalBytes: readResult.totalBytes,
              });
            }
            return {
              id: call.id,
              name: call.name,
              status: "completed",
              summary: readResult.truncated
                ? `Read ${pathSvc.basename(resolvedPath)} (truncated to ${MAX_VOICE_READ_FILE_BYTES} bytes).`
                : `Read ${pathSvc.basename(resolvedPath)}.`,
              response: {
                status: "ok",
                path: resolvedPath,
                content: readResult.content,
                ...(readResult.startLine !== undefined ? { startLine: readResult.startLine } : {}),
                ...(readResult.endLine !== undefined ? { endLine: readResult.endLine } : {}),
                ...(readResult.totalLines !== undefined
                  ? { totalLines: readResult.totalLines }
                  : {}),
                ...(readResult.nextStartLine !== undefined
                  ? { nextStartLine: readResult.nextStartLine }
                  : {}),
                startByte: readResult.startByte,
                endByte: readResult.endByte,
                ...(readResult.nextByteOffset !== undefined
                  ? { nextByteOffset: readResult.nextByteOffset }
                  : {}),
                totalBytes: readResult.totalBytes,
                truncated: readResult.truncated,
                ...(readResult.truncatedMidLine === true ? { truncatedMidLine: true } : {}),
                reachedEof: readResult.reachedEof,
                ...(advisoryText !== undefined ? { contextmd: advisoryText } : {}),
              },
            };
          }
        }
      }

      case "run_command": {
        if (!sessionScopes.includes(AuthOrchestrationOperateScope)) {
          return refuseMissingScope(AuthOrchestrationOperateScope);
        }
        const command = stringArg(args, "command");
        if (command.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Empty command rejected.",
            response: { status: "refused", error: "command is required and must be non-empty." },
          };
        }

        const threadOpt = yield* Effect.option(projections.getThread(threadId));
        if (Option.isNone(threadOpt) || threadOpt.value.deletedAt !== null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Thread not found.",
            response: { status: "refused", reason: "thread_not_found", error: "Thread not found." },
          };
        }
        if (threadOpt.value.runtimeMode !== "full-access") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: `run_command refused in ${threadOpt.value.runtimeMode} mode.`,
            response: {
              status: "refused",
              reason: "runtime_mode_restricted",
              runtimeMode: threadOpt.value.runtimeMode,
              message: `Direct shell execution via run_command requires a full-access thread, but this thread is in '${threadOpt.value.runtimeMode}' mode.`,
            },
          };
        }
        if (managedRuntimeCeiling !== undefined && managedRuntimeCeiling !== "full-access") {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: `run_command refused by managed runtime ceiling (${managedRuntimeCeiling}).`,
            response: {
              status: "refused",
              reason: "runtime_mode_ceiling_exceeded",
              runtimeMode: threadOpt.value.runtimeMode,
              maxRuntimeMode: managedRuntimeCeiling,
              message: `Direct shell execution via run_command requires full-access, but this server's managed policy caps runtime mode at '${managedRuntimeCeiling}'.`,
            },
          };
        }

        const baseDir = input.workspaceRoot ?? process.cwd();
        const rawCwd = stringArg(args, "cwd");
        const effectiveCwd =
          rawCwd.length === 0
            ? baseDir
            : Option.isSome(pathOpt)
              ? pathOpt.value.resolve(baseDir, expandHomePath(rawCwd, home))
              : expandHomePath(rawCwd, home);

        if (Option.isSome(fileSystemOpt)) {
          const cwdStat = yield* fileSystemOpt.value.stat(effectiveCwd).pipe(Effect.option);
          if (Option.isNone(cwdStat) || cwdStat.value.type !== "Directory") {
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Working directory not found.",
              response: {
                status: "refused",
                reason: "invalid_cwd",
                cwd: effectiveCwd,
                error: `Working directory does not exist or is not a directory: ${effectiveCwd}`,
              },
            };
          }
        }

        let advisoryText: string | undefined;
        if (input.contextmd !== undefined) {
          const pre = yield* input.contextmd.checkPreTool({
            tool: "run_command",
            toolInput: { command },
            cwd: effectiveCwd,
          });
          if (pre.blocked) {
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Blocked by ContextMD must-know-before rule.",
              response: {
                status: "refused",
                reason: "contextmd_must_know_before",
                command,
                blockedEntryIds: pre.blockedEntryIds,
                message: pre.blockMessage,
              },
            };
          }
          advisoryText = pre.advisoryText;
        }

        const defaultTimeout = input.shellTimeoutMs ?? DEFAULT_PROMACHOS_VOICE_SHELL_TIMEOUT_MS;
        const maxTimeout = Math.max(
          MIN_VOICE_SHELL_TIMEOUT_MS,
          input.maxShellTimeoutMs ?? MAX_PROMACHOS_VOICE_SHELL_TIMEOUT_MS,
        );
        const requestedTimeout = optionalPositiveIntArg(args, "timeoutMs");
        const effectiveTimeoutMs = Math.min(
          maxTimeout,
          Math.max(MIN_VOICE_SHELL_TIMEOUT_MS, requestedTimeout ?? defaultTimeout),
        );

        const result = yield* runBoundedShellCommand({
          command,
          cwd: effectiveCwd,
          platform,
          timeoutMs: effectiveTimeoutMs,
          maxOutputBytes: MAX_VOICE_RUN_COMMAND_OUTPUT_BYTES,
        });

        if (result.spawnError !== undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Failed to spawn command.",
            response: {
              status: "error",
              cwd: effectiveCwd,
              error: result.spawnError,
            },
          };
        }

        const failed =
          result.timedOut ||
          result.signal !== null ||
          (result.exitCode !== null && result.exitCode !== 0) ||
          EXIT_PRINTED_FAILURE.test(result.output);
        let failureContextmd: string | null = null;
        if (failed && input.contextmd !== undefined) {
          failureContextmd = yield* input.contextmd.checkCommandFailure({
            command,
            cwd: effectiveCwd,
            output: result.output,
          });
        }
        const combinedContextmd = [advisoryText, failureContextmd]
          .filter((part): part is string => typeof part === "string" && part.length > 0)
          .join("\n\n");

        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: result.timedOut
            ? `Command timed out after ${effectiveTimeoutMs}ms.`
            : result.exitCode === 0
              ? "Command exited with code 0."
              : `Command exited with code ${result.exitCode ?? "unknown"}.`,
          response: {
            status: result.timedOut ? "timed_out" : result.exitCode === 0 ? "ok" : "error",
            cwd: effectiveCwd,
            exitCode: result.exitCode,
            ...(result.signal !== null ? { signal: result.signal } : {}),
            timedOut: result.timedOut,
            ...(result.timedOut ? { timeoutMs: effectiveTimeoutMs } : {}),
            output: result.output,
            truncated: result.truncated,
            ...(combinedContextmd.length > 0 ? { contextmd: combinedContextmd } : {}),
          },
        };
      }

      case "t3_tool_search": {
        if (!sessionScopes.includes(AuthOrchestrationReadScope)) {
          return refuseMissingScope(AuthOrchestrationReadScope);
        }
        if (mcpBridge === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Chromeria MCP bridge is unavailable.",
            response: { status: "refused", error: "Chromeria MCP bridge is not available." },
          };
        }
        const query = stringArg(args, "query");
        const tools = yield* mcpBridge.searchTools(
          {
            threadId,
            sessionId: input.sessionId ?? `promachos-voice:${threadId}`,
            sessionScopes,
          },
          query,
        );
        return {
          id: call.id,
          name: call.name,
          status: "completed",
          summary: `Found ${tools.length} matching Chromeria MCP tools.`,
          response: boundVoiceMcpResponse({
            status: "ok",
            tools,
          }),
        };
      }

      case "t3_tool_call": {
        if (!sessionScopes.includes(AuthOrchestrationReadScope)) {
          return refuseMissingScope(AuthOrchestrationReadScope);
        }
        const targetName = stringArg(args, "name");
        if (targetName.length === 0) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Missing tool name for t3_tool_call.",
            response: boundVoiceMcpResponse({
              status: "refused",
              error: "name is required and must be non-empty.",
            }),
          };
        }
        const exclusion = voiceMcpToolExclusionReason(targetName);
        if (exclusion !== null) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: `Tool ${targetName.slice(0, 80)} is excluded from voice.`,
            response: boundVoiceMcpResponse({
              status: "refused",
              reason: "tool_excluded_from_voice",
              toolName: targetName,
              message: exclusion,
            }),
          };
        }
        if (mcpBridge === undefined) {
          return {
            id: call.id,
            name: call.name,
            status: "refused",
            summary: "Chromeria MCP bridge is unavailable.",
            response: boundVoiceMcpResponse({
              status: "refused",
              error: "Chromeria MCP bridge is not available.",
            }),
          };
        }
        const toolArgs = asRecordArg(args, "arguments") ?? {};
        const outcome = yield* mcpBridge.callTool(
          {
            threadId,
            sessionId: input.sessionId ?? `promachos-voice:${threadId}`,
            sessionScopes,
          },
          targetName,
          toolArgs,
        );
        return {
          id: call.id,
          name: call.name,
          status: outcome.status,
          summary: outcome.summary,
          response: boundVoiceMcpResponse(outcome.response),
        };
      }

      default: {
        if (DIRECT_VOICE_MCP_TOOLS.has(call.name)) {
          if (mcpBridge === undefined) {
            return {
              id: call.id,
              name: call.name,
              status: "refused",
              summary: "Chromeria MCP bridge is unavailable.",
              response: boundVoiceMcpResponse({
                status: "refused",
                error: "Chromeria MCP bridge is not available.",
              }),
            };
          }
          const outcome = yield* mcpBridge.callTool(
            {
              threadId,
              sessionId: input.sessionId ?? `promachos-voice:${threadId}`,
              sessionScopes,
            },
            call.name,
            args ?? {},
          );
          return {
            id: call.id,
            name: call.name,
            status: outcome.status,
            summary: outcome.summary,
            response: boundVoiceMcpResponse(outcome.response),
          };
        }
        return {
          id: call.id,
          name: call.name,
          status: "refused",
          summary: `Unknown tool ${call.name}.`,
          response: {
            status: "refused",
            error: `Unknown tool: ${call.name}`,
          },
        };
      }
    }
  },
);
