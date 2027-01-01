import type { PreparedConnection } from "@t3tools/client-runtime/connection";
import { createEnvironmentRpcCommand, runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  PROMACHOS_VOICE_WS_METHODS,
  type PromachosGetVoiceCallTranscriptInput,
  type PromachosStartVoiceCallInput,
  type PromachosStartVoiceCallResult,
  type PromachosVoiceCallTranscript,
} from "@t3tools/contracts/promachosVoice";
import * as Cause from "effect/Cause";

import { connectionAtomRuntime } from "../../../connection/runtime";
import { appAtomRegistry } from "../../../rpc/atomRegistry";

const promachosVoiceRpcCommands = {
  startVoiceCall: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:promachos:start-voice-call",
    tag: PROMACHOS_VOICE_WS_METHODS.startVoiceCall,
  }),
  getVoiceCallTranscript: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:promachos:get-voice-call-transcript",
    tag: PROMACHOS_VOICE_WS_METHODS.getVoiceCallTranscript,
  }),
} as const;

/**
 * Resolves the server-returned `/ws/promachos-voice` path against the active environment's
 * WebSocket origin (`prepared.socketUrl`), preserving `ws:`/`wss:`, host, and port across
 * Vite dev proxy, hosted web, Electron, and T3 Connect without ever hardcoding localhost.
 */
export function resolvePromachosVoiceWsUrl(
  prepared: Pick<PreparedConnection, "socketUrl" | "httpBaseUrl">,
  started: Pick<PromachosStartVoiceCallResult, "wsPath" | "token" | "callId" | "threadId">,
): string {
  const baseSource =
    prepared.socketUrl ||
    prepared.httpBaseUrl.replace(/^http:/i, "ws:").replace(/^https:/i, "wss:");
  const url = new URL(started.wsPath, baseSource);
  url.search = "";
  url.searchParams.set("token", started.token);
  url.searchParams.set("callId", started.callId);
  url.searchParams.set("threadId", started.threadId);
  return url.toString();
}

export async function startPromachosVoiceCall(
  environmentId: EnvironmentId,
  input: PromachosStartVoiceCallInput,
): Promise<PromachosStartVoiceCallResult> {
  const result = await runAtomCommand(
    appAtomRegistry,
    promachosVoiceRpcCommands.startVoiceCall,
    { environmentId, input },
    { label: "promachos:start-voice-call", reportFailure: false, reportDefect: false },
  );
  if (result._tag === "Success") {
    return result.value;
  }
  const failure = Cause.squash(result.cause);
  throw failure instanceof Error ? failure : new Error(String(failure));
}

export async function getPromachosVoiceCallTranscript(
  environmentId: EnvironmentId,
  input: PromachosGetVoiceCallTranscriptInput,
): Promise<PromachosVoiceCallTranscript> {
  const result = await runAtomCommand(
    appAtomRegistry,
    promachosVoiceRpcCommands.getVoiceCallTranscript,
    { environmentId, input },
    { label: "promachos:get-voice-call-transcript", reportFailure: false, reportDefect: false },
  );
  if (result._tag === "Success") {
    return result.value;
  }
  const failure = Cause.squash(result.cause);
  throw failure instanceof Error ? failure : new Error(String(failure));
}

/** Format call duration in seconds as `MM:SS` (e.g. `00:42`, `12:05`). */
export function formatVoiceCallDuration(durationSeconds: number): string {
  const safe = Number.isFinite(durationSeconds) ? Math.max(0, Math.floor(durationSeconds)) : 0;
  const minutes = Math.floor(safe / 60);
  const seconds = safe % 60;
  return `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}
